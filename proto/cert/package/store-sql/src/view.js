import { sqlCell, sqlJson } from './db.js'

export const viewState = async (db) => {
  const state = sqlJson(await sqlCell(db, 'SELECT cert.view_state()'), [])
  return Array.isArray(state) && state.length === 2 ? state : [[], []]
}
