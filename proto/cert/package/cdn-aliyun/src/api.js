import { acs3Host } from '@anydb/cert-sign/acs3'

const ESA_HOST = 'esa.cn-hangzhou.aliyuncs.com',
  ESA_VER = '2024-09-10'

export const CDN_HOST = 'cdn.aliyuncs.com',
  CDN_VER = '2018-05-10',
  CAS_HOST = 'cas.aliyuncs.com',
  CAS_VER = '2020-04-07'

export const cdnOpen = (ak, sk, fetch_impl = fetch) => {
    const request = (
      host,
      action,
      version,
      param_li = [],
      method = 'POST',
      query_li = [],
      signal
    ) =>
      acs3Host(
        ak,
        sk,
        host,
        action,
        version,
        param_li,
        method,
        query_li,
        fetch_impl,
        signal
      )
    return async (host, action, version, query_li = [], method = 'POST') =>
      method === 'FORM'
        ? request(host, action, version, query_li, 'POST', [], undefined)
        : request(host, action, version, [], method, query_li, undefined)
  },
  esaOpen = (ak, sk, fetch_impl = fetch) => {
    const query = (action, param_li, method) =>
        acs3Host(
          ak,
          sk,
          ESA_HOST,
          action,
          ESA_VER,
          [],
          method,
          param_li,
          fetch_impl,
          undefined
        ),
      form = (action, param_li) =>
        acs3Host(
          ak,
          sk,
          ESA_HOST,
          action,
          ESA_VER,
          param_li,
          'POST',
          [],
          fetch_impl,
          undefined
        )
    return (action, param_li = [], method = 'GET') =>
      method === 'FORM'
        ? form(action, param_li)
        : query(action, param_li, method)
  }
