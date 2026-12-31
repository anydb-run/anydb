// Plain text table rendering shared by the inventory list and the audits.

export const tablePrint = (head_li, row_li) => {
  const line_li = [head_li, ...row_li],
    width_li = head_li.map((_, i) =>
      Math.max(...line_li.map((line) => line[i].length))
    ),
    format = (line) =>
      line
        .map((cell, i) => cell.padEnd(width_li[i]))
        .join('  ')
        .trimEnd()
  console.log(format(head_li))
  console.log(width_li.map((width) => '-'.repeat(width)).join('  '))
  for (const line of row_li) {
    console.log(format(line))
  }
}
