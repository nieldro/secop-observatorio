"""Pruebas de las reglas de silver ejecutando el mismo SQL en DuckDB."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Any

import duckdb
import pytest

from secop_observatorio.silver_sql import REQUIRED_RAW_COLUMNS, silver_select_sql

NOW = "TIMESTAMP '2026-12-28 00:00:00'"
SENSITIVE = (
    "nombre_del_banco",
    "tipo_de_cuenta",
    "n_mero_de_cuenta",
    "nombre_representante_legal",
    "identificaci_n_representante_legal",
    "nombre_ordenador_del_gasto",
    "nombre_supervisor",
    "nombre_ordenador_de_pago",
    "documento_proveedor",
    "proveedor_adjudicado",
)


def valid_row(**overrides: str | None) -> dict[str, str | None]:
    row: dict[str, str | None] = dict.fromkeys(REQUIRED_RAW_COLUMNS)
    row.update(
        nombre_entidad="ALCALDIA MUNICIPAL DE MELGAR",
        nit_entidad="890701933",
        id_contrato="CO1.PCCNTR.1",
        estado_contrato="terminado",
        modalidad_de_contratacion="Contratación directa",
        tipodocproveedor="Cédula de Ciudadanía",
        documento_proveedor="14247086",
        proveedor_adjudicado="ANSELMO CRUZ RODRIGUEZ",
        fecha_de_firma="2024-07-31T20:45:05.472",
        fecha_de_inicio_del_contrato="2024-07-31T23:00:00.000",
        fecha_de_fin_del_contrato="2024-12-31T12:00:00.000",
        ultima_actualizacion="2025-01-21T09:45:28.049",
        valor_del_contrato="9900000",
        valor_pagado="9900000",
        dias_adicionados="0",
        _source="jbjy-vk9h",
        _batch_id="b1",
        _ingested_at="2026-12-28T10:00:00+00:00",
    )
    row.update(overrides)
    return row


def run(rows: list[dict[str, str | None]], *, salt: str = "sal-de-prueba") -> list[dict[str, Any]]:
    con = duckdb.connect()
    columns = [c for c in REQUIRED_RAW_COLUMNS if c != "urlproceso"]
    con.execute(
        "CREATE TABLE staging (" + ", ".join(f"{c} VARCHAR" for c in columns) + ", _url VARCHAR)"
    )
    placeholders = ", ".join("?" for _ in range(len(columns) + 1))
    con.executemany(
        f"INSERT INTO staging VALUES ({placeholders})",
        [[r[c] for c in columns] + ["https://secop.example/proceso"] for r in rows],
    )
    con.execute(
        f"CREATE VIEW src AS SELECT {', '.join(columns)}, {{'url': _url}} AS urlproceso "
        "FROM staging"
    )
    con.execute("CREATE TABLE cfg AS SELECT ? AS salt", [salt])
    sql = silver_select_sql("src", hash_fn=lambda e: f"sha256({e})", now_expr=NOW)
    cursor = con.execute(sql)
    names = [d[0] for d in cursor.description]
    return [dict(zip(names, values, strict=True)) for values in cursor.fetchall()]


def one(**overrides: str | None) -> dict[str, Any]:
    (result,) = run([valid_row(**overrides)])
    return result


def test_valid_row_is_typed_and_not_rejected() -> None:
    r = one()
    assert r["motivos_rechazo"] == ""
    assert r["valor_del_contrato"] == Decimal("9900000.00")
    assert r["fecha_de_firma"] == datetime(2024, 7, 31, 20, 45, 5, 472000)
    assert r["dias_adicionados"] == 0
    assert r["url_proceso"] == "https://secop.example/proceso"
    assert r["dq_fechas_invertidas"] is False


@pytest.mark.parametrize("sentinel", ["No Definido", "no definido", "Sin Descripcion", "", "   "])
def test_sentinel_values_become_null(sentinel: str) -> None:
    assert one(ciudad=sentinel)["ciudad"] is None


def test_natural_person_is_pseudonymized_and_name_dropped() -> None:
    r = one()
    assert r["proveedor_tipo_persona"] == "natural"
    assert r["proveedor_nombre"] is None
    assert r["proveedor_id"] not in (None, "14247086")
    assert len(r["proveedor_id"]) == 64  # sha256 hexadecimal


def test_pseudonym_is_stable_per_salt_and_changes_with_salt() -> None:
    a = run([valid_row()], salt="uno")[0]["proveedor_id"]
    b = run([valid_row()], salt="uno")[0]["proveedor_id"]
    c = run([valid_row()], salt="dos")[0]["proveedor_id"]
    assert a == b
    assert a != c


def test_document_formatting_does_not_change_the_pseudonym() -> None:
    plain = one(documento_proveedor="14247086")["proveedor_id"]
    dotted = one(documento_proveedor="14.247.086.")["proveedor_id"]
    assert plain == dotted


def test_legal_entity_keeps_nit_and_name() -> None:
    r = one(
        tipodocproveedor="NIT", documento_proveedor="860002400", proveedor_adjudicado="ACME SAS"
    )
    assert r["proveedor_tipo_persona"] == "juridica"
    assert r["proveedor_id"] == "860002400"
    assert r["proveedor_nombre"] == "ACME SAS"


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"valor_del_contrato": "0"}, "valor_no_positivo"),
        ({"valor_del_contrato": "-5"}, "valor_no_positivo"),
        ({"valor_del_contrato": "abc"}, "valor_nulo"),
        ({"valor_del_contrato": None}, "valor_nulo"),
        ({"fecha_de_firma": None}, "sin_fecha_de_firma"),
        ({"fecha_de_firma": "no es fecha"}, "sin_fecha_de_firma"),
        ({"fecha_de_firma": "2027-06-01T00:00:00.000"}, "firma_futura"),
        ({"documento_proveedor": "No Definido"}, "sin_proveedor"),
        ({"documento_proveedor": None}, "sin_proveedor"),
        ({"tipodocproveedor": "No Definido"}, "sin_proveedor"),
    ],
)
def test_hard_rules_send_the_row_to_quarantine(
    overrides: dict[str, str | None], reason: str
) -> None:
    assert reason in one(**overrides)["motivos_rechazo"].split(",")


def test_several_reasons_are_all_reported() -> None:
    motivos = one(valor_del_contrato="0", fecha_de_firma=None)["motivos_rechazo"]
    assert set(motivos.split(",")) == {"valor_no_positivo", "sin_fecha_de_firma"}


def test_soft_flags_do_not_reject() -> None:
    r = one(
        fecha_de_fin_del_contrato="2024-01-01T00:00:00.000",
        valor_pagado="99999999",
    )
    assert r["motivos_rechazo"] == ""
    assert r["dq_fechas_invertidas"] is True
    assert r["dq_pagado_mayor_valor"] is True


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Contratación directa", "Contratación directa"),
        ("Contratación Directa (con ofertas)", "Contratación directa"),
        ("Contratación régimen especial (con ofertas)", "Régimen especial"),
        ("Mínima cuantía", "Mínima cuantía"),
        ("Seleccion Abreviada Menor Cuantia Sin Manifestacion Interes", "Selección abreviada"),
        ("Selección abreviada subasta inversa", "Selección abreviada"),
        ("Concurso de méritos abierto", "Concurso de méritos"),
        ("Licitación pública Obra Publica", "Licitación pública"),
        ("Licitación Pública Acuerdo Marco de Precios", "Licitación pública"),
        ("Algo nuevo", "Otra"),
    ],
)
def test_modalidad_variants_are_grouped(raw: str, expected: str) -> None:
    assert one(modalidad_de_contratacion=raw)["modalidad_normalizada"] == expected


def test_modalidad_missing_stays_null() -> None:
    assert one(modalidad_de_contratacion="No Definido")["modalidad_normalizada"] is None


def test_latest_version_wins_within_a_batch() -> None:
    rows = [
        valid_row(valor_del_contrato="100", ultima_actualizacion="2025-01-01T00:00:00.000"),
        valid_row(valor_del_contrato="200", ultima_actualizacion="2025-06-01T00:00:00.000"),
        valid_row(valor_del_contrato="300", ultima_actualizacion=None),
    ]
    (r,) = run(rows)
    assert r["valor_del_contrato"] == Decimal("200.00")


def test_ingestion_time_breaks_ties_when_there_is_no_update_date() -> None:
    rows = [
        valid_row(valor_del_contrato="1", ultima_actualizacion=None, _ingested_at="2026-01-01"),
        valid_row(valor_del_contrato="2", ultima_actualizacion=None, _ingested_at="2026-02-01"),
    ]
    (r,) = run(rows)
    assert r["valor_del_contrato"] == Decimal("2.00")


def test_row_hash_changes_only_when_business_data_changes() -> None:
    base = one()["_row_hash"]
    assert one(_batch_id="otro", _ingested_at="2027-01-01")["_row_hash"] == base
    assert one(valor_del_contrato="9900001")["_row_hash"] != base


def test_sensitive_columns_never_reach_silver() -> None:
    columns = set(one())
    assert columns.isdisjoint(SENSITIVE)
    assert not {c for c in columns if "banco" in c or "cuenta" in c or "supervisor" in c}
