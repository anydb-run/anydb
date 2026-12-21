import { isMap, isScalar, isSeq, parseDocument } from 'yaml'

const ACTION_REF_RE = /^([A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+)(\/[^@]*)?@(.+)$/

// Parses a GitHub Action `uses` value; returns null for local or docker refs.
export const actionRefParse = (raw) => {
  if (typeof raw !== 'string') return null
  const value = raw.trim()
  if (
    !value ||
    value.startsWith('./') ||
    value.startsWith('../') ||
    value.startsWith('docker://')
  ) {
    return null
  }
  const match = value.match(ACTION_REF_RE)
  if (!match) return null
  return {
    repo: match[1],
    subpath: match[2] || '',
    ref: match[3]
  }
}

const collectUsesNode = (node, jobId, label, out) => {
  if (!isScalar(node) || typeof node.value !== 'string') return
  const parsed = actionRefParse(node.value)
  if (!parsed) return
  out.push({ node, jobId, label, ...parsed })
}

// Reads a workflow YAML AST while retaining comments, spacing, and formatting.
export const workflowRead = async (path) => {
  const text = await Bun.file(path).text()
  const doc = parseDocument(text, { keepSourceTokens: true })
  if (doc.errors.length > 0) {
    throw new Error(`YAML parse error in ${path}: ${doc.errors[0].message}`)
  }
  const refList = []
  const jobs = doc.get('jobs', true)
  if (isMap(jobs)) {
    for (const pair of jobs.items) {
      const jobId = isScalar(pair.key) ? String(pair.key.value) : 'unknown'
      const job = pair.value
      if (!isMap(job)) continue
      const jobUses = job.get('uses', true)
      if (jobUses)
        collectUsesNode(jobUses, jobId, `jobs.${jobId}.uses`, refList)
      const steps = job.get('steps', true)
      if (isSeq(steps)) {
        for (let i = 0; i < steps.items.length; i++) {
          const step = steps.items[i]
          if (!isMap(step)) continue
          const stepUses = step.get('uses', true)
          if (stepUses) {
            collectUsesNode(
              stepUses,
              jobId,
              `jobs.${jobId}.steps[${i}].uses`,
              refList
            )
          }
        }
      }
    }
  }
  return { path, doc, text, refList }
}

// Applies resolved action refs in place and reports every changed scalar.
export const workflowApplyRefs = (wf, resolvedMap) => {
  const changeList = []
  for (const item of wf.refList) {
    const nextRef = resolvedMap.get(item.repo)
    if (!nextRef || nextRef === item.ref) continue
    const oldVal = `${item.repo}${item.subpath}@${item.ref}`
    const newVal = `${item.repo}${item.subpath}@${nextRef}`
    item.node.value = newVal
    changeList.push({ key: item.label, oldVal, newVal })
  }
  return {
    text: changeList.length > 0 ? wf.doc.toString({ lineWidth: 0 }) : wf.text,
    changeList
  }
}
