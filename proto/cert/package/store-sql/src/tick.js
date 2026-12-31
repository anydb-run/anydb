import { sqlOne, sqlJson } from './db.js'
import {
  TICK_ACME,
  TICK_DNS,
  TICK_CDN,
  TICK_CF,
  TICK_PUSH,
  TICK_ALERT,
  TICK_BINDING,
  TICK_ACCOUNT
} from './constant.js'

export const tickClaim = async (db, min, saas_flag, account_li, site_li) => {
  const row = account_li
    ? await sqlOne(db, 'SELECT * FROM cert.tick($1,$2,$3::jsonb,$4::jsonb)', [
        min,
        saas_flag,
        JSON.stringify(account_li),
        JSON.stringify(site_li)
      ])
    : await sqlOne(db, 'SELECT * FROM cert.tick($1,$2)', [min, saas_flag])
  return [
    sqlJson(row?.[TICK_ACME]),
    sqlJson(row?.[TICK_DNS]),
    sqlJson(row?.[TICK_CDN]),
    Boolean(row?.[TICK_CF]),
    sqlJson(row?.[TICK_PUSH]),
    sqlJson(row?.[TICK_ALERT]),
    sqlJson(row?.[TICK_BINDING], null),
    sqlJson(row?.[TICK_ACCOUNT])
  ]
}
