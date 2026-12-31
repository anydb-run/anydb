// Peels the package selectors out of forwarded cargo flags, so a caller can
// rebuild its own `-p` invocations while keeping every other flag in place.
//
// Cargo accepts `-p <pkg>`, `-p<pkg>`, `-p=<pkg>`, `--package <pkg>` and
// `--package=<pkg>`.

import { usageFail } from '../cli/arg.js'

export const pkgArgExtract = (arg_li) => {
  const pkg_li = [],
    build_arg_li = []
  for (let i = 0; i < arg_li.length; ++i) {
    const arg = arg_li[i]
    if (arg === '-p' || arg === '--package') {
      const val = arg_li[++i]
      if (!val) usageFail('missing value for ' + arg)
      pkg_li.push(val)
    } else if (arg.startsWith('--package=')) {
      const val = arg.slice('--package='.length)
      if (!val) usageFail('missing value for --package')
      pkg_li.push(val)
    } else if (arg.startsWith('-p=')) {
      const val = arg.slice('-p='.length)
      if (!val) usageFail('missing value for -p')
      pkg_li.push(val)
    } else if (arg.startsWith('-p') && arg.length > 2) {
      pkg_li.push(arg.slice(2))
    } else {
      build_arg_li.push(arg)
    }
  }
  return [pkg_li, build_arg_li]
}
