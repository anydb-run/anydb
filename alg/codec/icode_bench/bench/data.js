// Verified dual-arch benchmark numbers from `cargo bench -p icode_bench --bench bench`.
// Each metric tuple is `[bitcode_0_6_9, icode]` in microseconds (latency) or byte count (size).
export const HOST_LI = [
    {
      name: 'Apple M2 Max',
      arch: 'darwin · aarch64 · NEON',
      label: 'Apple M2 Max (`darwin · aarch64 · NEON`)',
      row_li: [
        {
          id: 'log',
          note: '10k structured log records',
          ser: [77.23, 91.8],
          de: [768.23, 571.27],
          bor: [39.8, 33.27],
          zt: [1513, 981.21]
        },
        {
          id: 'mesh',
          note: '125k 3D triangles (9x f32)',
          ser: [983.57, 614.68],
          de: [480.35, 267.92],
          bor: null,
          zt: [9112, 6666]
        },
        {
          id: 'minecraft_savedata',
          note: '500 nested player structs',
          ser: [68.4, 76.78],
          de: [642.37, 495.14],
          bor: [101.64, 93.85],
          zt: [433.61, 69.39]
        },
        {
          id: 'mk48',
          note: '1k updates & entity contacts',
          ser: [513.32, 373.34],
          de: [1174, 1122],
          bor: null,
          zt: [1679, 1096]
        }
      ]
    },
    {
      name: 'AMD EPYC',
      arch: 'linux · x86_64 · AVX2',
      label: 'AMD EPYC (`linux · x86_64 · AVX2`)',
      row_li: [
        {
          id: 'log',
          note: '10k structured log records',
          ser: [226.58, 359.95],
          de: [4024, 2087],
          bor: [109.25, 107.78],
          zt: [4641, 2660]
        },
        {
          id: 'mesh',
          note: '125k 3D triangles (9x f32)',
          ser: [3559, 3399],
          de: [1909, 1686],
          bor: null,
          zt: [34625, 23907]
        },
        {
          id: 'minecraft_savedata',
          note: '500 nested player structs',
          ser: [236.15, 318.18],
          de: [2128, 1989],
          bor: [327.13, 321.53],
          zt: [1234, 195.38]
        },
        {
          id: 'mk48',
          note: '1k updates & entity contacts',
          ser: [1585, 1329],
          de: [3962, 5013],
          bor: null,
          zt: [5920, 4137]
        }
      ]
    }
  ],
  SIZE_LI = [
    {
      id: 'log',
      note: '10k structured logs',
      raw: [703710, 359683],
      zlib: [288826, 226464],
      zstd: [227322, 192806]
    },
    {
      id: 'mesh',
      note: '125k 3D triangles',
      raw: [6000006, 5250144],
      zlib: [5182295, 5040868],
      zstd: [4921841, 4799381]
    },
    {
      id: 'minecraft_savedata',
      note: '500 nested structs',
      raw: [332191, 156862],
      zlib: [204706, 156273],
      zstd: [186567, 156874]
    },
    {
      id: 'mk48',
      note: '1k binary entities',
      raw: [971318, 913257],
      zlib: [878034, 849306],
      zstd: [850340, 832939]
    }
  ],
  PARITY_LI = [
    { id: 'log', len: 359683, fnv64: 'ae40c2cd791b66c6' },
    { id: 'mesh', len: 5250144, fnv64: '6ab72c4a89c7fda2' },
    { id: 'minecraft_savedata', len: 156862, fnv64: 'ada2d1815cc1d466' },
    { id: 'mk48', len: 913257, fnv64: '7545264a7b42761f' }
  ]
