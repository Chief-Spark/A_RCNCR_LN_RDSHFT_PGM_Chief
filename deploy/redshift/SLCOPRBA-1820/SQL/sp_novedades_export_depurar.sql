-- HU SLCOPRBA-1820 | Subtarea SLCOPRBA-1901 (PGM) - UNLOAD Calculo RECONOCER
-- ============================================================
-- sp_novedades_export_depurar  (Reconocer / Novedades hacia la cuenta Batch)
-- Helper del Exportador de Novedades: deja UNA fila por llave (pk, sk) en la
-- staging de una tabla antes de su UNLOAD, y aparta las repetidas en
-- bdm_datos.nov_export_descartes (42_ddl_nov_export_descartes, strct).
--
-- POR QUE AVISA Y NO DETIENE: el exportador es el ultimo paso del Calculo,
-- detras de horas de Unificacion, Ordenamiento y Novedades. Un control de
-- calidad no debe tumbar esa cadena. Las llaves repetidas tampoco deben
-- llegar a los consumidores: el S3 Import de DynamoDB se queda con una fila
-- cualquiera sin avisar, y el COPY del Bureau (sp_cargar_novedad) aborta la
-- tabla entera. Por eso se exporta una fila por llave y se deja evidencia.
--
-- CUAL SE QUEDA: la de fecha_actualizacion mas reciente; si empatan, la de
-- lote mas alto. Las siete staging traen esas dos columnas (son las mismas
-- que usa la firma del exportador). Entre filas que empatan tambien en eso,
-- Redshift elige una: en la practica son copias de la misma fila.
--
-- COSTE: con cero repetidos es UN GROUP BY sobre la staging y nada mas. Solo
-- si hay repetidos se reescribe la staging (CTAS + DROP COLUMN + RENAME),
-- conservando columnas y orden, que son contrato del CSV.
--
-- Objeto en bdm_datos; idempotente (CREATE OR REPLACE PROCEDURE). NONATOMIC
-- (ALTER TABLE ... DROP COLUMN no corre dentro de una transaccion y la cadena
-- de CALL es NONATOMIC). UTF-8 sin BOM. ASCII sin acentos.
--
-- in_tabla_stg = staging calificada 'bdm_tempo.stg_nov_export_...' con pk, sk.
-- in_tabla     = nombre de la mat_* (va a la cuarentena).
-- in_run_id    = run_id de la corrida del exportador.
-- ============================================================

CREATE OR REPLACE PROCEDURE bdm_datos.sp_novedades_export_depurar(
    in_tabla_stg VARCHAR,
    in_tabla     VARCHAR,
    in_run_id    VARCHAR
)
NONATOMIC
LANGUAGE plpgsql
AS $$
DECLARE
  v_llaves     BIGINT;
  v_sobrantes  BIGINT;
  v_nombre     VARCHAR(128);
  v_msg        VARCHAR(600);
BEGIN
  DROP TABLE IF EXISTS tmp_nov_export_rep;
  EXECUTE 'CREATE TEMP TABLE tmp_nov_export_rep AS '
       || 'SELECT pk, sk, COUNT(*) AS filas FROM ' || in_tabla_stg
       || ' GROUP BY pk, sk HAVING COUNT(*) > 1';

  -- Lectura dinamica: la temporal se recrea en cada llamada de la misma sesion
  -- y una sentencia estatica podria quedar atada al plan de la anterior.
  EXECUTE 'SELECT COUNT(*), COALESCE(SUM(filas - 1), 0) FROM tmp_nov_export_rep'
    INTO v_llaves, v_sobrantes;

  IF v_llaves > 0 THEN
    EXECUTE 'INSERT INTO bdm_datos.nov_export_descartes '
         || '(run_id, tabla, pk, sk, filas, descartadas, fecha_hora) '
         || 'SELECT ''' || REPLACE(in_run_id, '''', '') || ''', '''
         || REPLACE(in_tabla, '''', '') || ''', '
         || 'LEFT(pk, 500), LEFT(sk, 4000), filas, filas - 1, GETDATE() '
         || 'FROM tmp_nov_export_rep';

    v_nombre := SPLIT_PART(in_tabla_stg, '.', 2);
    EXECUTE 'DROP TABLE IF EXISTS ' || in_tabla_stg || '_dd';
    EXECUTE 'CREATE TABLE ' || in_tabla_stg || '_dd AS '
         || 'SELECT * FROM (SELECT s.*, ROW_NUMBER() OVER ('
         || 'PARTITION BY s.pk, s.sk '
         || 'ORDER BY s.fecha_actualizacion DESC NULLS LAST, s.lote DESC NULLS LAST'
         || ') AS rn_depura FROM ' || in_tabla_stg || ' s) d WHERE d.rn_depura = 1';
    EXECUTE 'ALTER TABLE ' || in_tabla_stg || '_dd DROP COLUMN rn_depura';
    EXECUTE 'DROP TABLE ' || in_tabla_stg;
    EXECUTE 'ALTER TABLE ' || in_tabla_stg || '_dd RENAME TO ' || v_nombre;

    v_msg := 'sp_novedades_export_depurar AVISO ' || in_tabla || ': '
          || v_llaves::VARCHAR || ' llaves repetidas, '
          || v_sobrantes::VARCHAR || ' filas apartadas en bdm_datos.nov_export_descartes (run_id='
          || in_run_id || ')';
    RAISE WARNING '%', v_msg;
  END IF;

  DROP TABLE IF EXISTS tmp_nov_export_rep;
END;
$$;
