#!/usr/bin/env bun
import {
  BUNDLE_NAME_LI,
  SQL_FILE_LI,
  cliOptParse,
  deployApply,
  deployReqLiBuild,
  rollbackRun,
  sqlBundleRead,
  summaryFormat,
  workerBundleBuild
} from './package/worker/src/deploy.js'

const ROOT_DIR = import.meta.dirname,
  USAGE_TEXT =
    'Usage: bun deploy.js [deploy] [--dry-run] [--skip-sql] [--tenant-id N] [--db-name NAME] [--ops-binding NAME] [--admin-url URL] [--api-token TOKEN] [--pg-dsn DSN]\n' +
    '       bun deploy.js rollback [--dry-run] [--pg-dsn DSN]',
  main = async () => {
    const [
      dry_run,
      skip_sql,
      tenant_id,
      db_name,
      ops_binding,
      admin_url,
      admin_token,
      pg_dsn,
      cert_config,
      alert_url,
      help,
      rollback
    ] = cliOptParse(process.argv.slice(2), process.env)
    if (help) {
      console.log(USAGE_TEXT)
      return
    }
    if (rollback) {
      console.log(await rollbackRun(ROOT_DIR + '/sql', dry_run, pg_dsn))
      return
    }
    if (!dry_run && !cert_config) throw Error('Missing CERT_CONFIG')
    if (!dry_run && !alert_url) throw Error('Missing ALERT_WEBHOOK_URL')
    const sql_li = await sqlBundleRead(ROOT_DIR + '/sql', SQL_FILE_LI),
      [, code_byte_len, data_b64] = await workerBundleBuild(
        ROOT_DIR + '/package/worker/src/index.js'
      ),
      req_li = deployReqLiBuild(
        tenant_id,
        db_name,
        ops_binding,
        code_byte_len,
        data_b64,
        cert_config,
        alert_url,
        BUNDLE_NAME_LI
      )
    if (!dry_run)
      await deployApply(
        sql_li,
        req_li,
        skip_sql,
        pg_dsn,
        admin_url,
        admin_token
      )
    console.log(summaryFormat(sql_li, req_li, dry_run, skip_sql))
  }

await main()
