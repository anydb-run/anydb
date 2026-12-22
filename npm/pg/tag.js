// Optional tagged-template helper for @anydb.run/pg/tag.

import { ERR_CONFIG, pgErr } from './pgErr.js'

export const tagBuild = (string_li, val_li) => {
  let sql = string_li[0]
  for (let i = 0; i < val_li.length; ++i)
    sql += '$' + (i + 1) + string_li[i + 1]
  return [sql, val_li]
}

export const tagCreate = (db) => {
  if (!db || typeof db.prepare !== 'function')
    throw pgErr(ERR_CONFIG, 'tagCreate requires a D1-style database')
  const tag = (string_li, ...val_li) => {
    const [sql, param_li] = tagBuild(string_li, val_li)
    return db
      .prepare(sql)
      .bind(...param_li)
      .all()
  }
  tag.raw = (string_li, ...val_li) => {
    const [sql, param_li] = tagBuild(string_li, val_li)
    return db
      .prepare(sql)
      .bind(...param_li)
      .raw()
  }
  tag.first = (string_li, ...val_li) => {
    const [sql, param_li] = tagBuild(string_li, val_li)
    return db
      .prepare(sql)
      .bind(...param_li)
      .first()
  }
  tag.run = (string_li, ...val_li) => {
    const [sql, param_li] = tagBuild(string_li, val_li)
    return db
      .prepare(sql)
      .bind(...param_li)
      .run()
  }
  return tag
}

export default tagCreate
