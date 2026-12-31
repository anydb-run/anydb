import { b64uEncode, derToPem, utf8 } from '@anydb/cert-core/encoding'
import {
  derBitStr,
  derInt,
  derOctet,
  derOid,
  derSeq,
  derSet,
  derTag,
  derUtf8
} from '@anydb/cert-core/der'

const OID_CN = [0x55, 0x04, 0x03],
  OID_EXT_REQ = [0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x09, 0x0e],
  OID_SAN = [0x55, 0x1d, 0x11],
  OID_ECDSA_SHA256 = [0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02],
  p1363ToDer = (sig) => {
    const half = sig.length / 2
    return derSeq([derInt(sig.subarray(0, half)), derInt(sig.subarray(half))])
  },
  sanExtBuild = (san_li) => {
    const dns_li = san_li.map((name) => derTag(0x82, utf8(name))),
      san_seq = derSeq(dns_li),
      ext = derSeq([derOid(OID_SAN), derOctet(san_seq)]),
      ext_seq = derSeq([ext]),
      attr = derSeq([derOid(OID_EXT_REQ), derSet([ext_seq])])
    return derTag(0xa0, attr)
  }

export const CSR_KEY = 0,
  CSR_DER_B64U = 1,
  csrCreate = async (domain, san_li = [domain, '*.' + domain]) => {
    const pair = await crypto.subtle.generateKey(
        { name: 'ECDSA', namedCurve: 'P-256' },
        true,
        ['sign', 'verify']
      ),
      pkcs8 = new Uint8Array(
        await crypto.subtle.exportKey('pkcs8', pair.privateKey)
      ),
      spki = new Uint8Array(
        await crypto.subtle.exportKey('spki', pair.publicKey)
      ),
      subject = derSeq([derSet([derSeq([derOid(OID_CN), derUtf8(domain)])])]),
      info = derSeq([
        derInt(Uint8Array.of(0)),
        subject,
        spki,
        sanExtBuild(san_li)
      ]),
      sig_raw = new Uint8Array(
        await crypto.subtle.sign(
          { name: 'ECDSA', hash: 'SHA-256' },
          pair.privateKey,
          info
        )
      ),
      sig_alg = derSeq([derOid(OID_ECDSA_SHA256)]),
      csr_der = derSeq([info, sig_alg, derBitStr(p1363ToDer(sig_raw))])
    return [derToPem(pkcs8, 'PRIVATE KEY'), b64uEncode(csr_der)]
  }
