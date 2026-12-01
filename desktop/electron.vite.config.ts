import react from '@vitejs/plugin-react'
import { defineConfig, externalizeDepsPlugin } from 'electron-vite'
import { execFileSync } from 'node:child_process'
import path from 'node:path'

const buildCommit = execFileSync('git', ['rev-parse', '--short', 'HEAD'], { encoding: 'utf8' }).trim()
const buildTime = new Date().toISOString()

export default defineConfig({
  main: {
    define: {
      __ASTRA_BUILD_COMMIT__: JSON.stringify(buildCommit),
      __ASTRA_BUILD_TIME__: JSON.stringify(buildTime),
      __ASTRA_UPDATE_FEED_URL__: JSON.stringify(process.env.ASTRA_DESKTOP_UPDATE_FEED_URL || ''),
    },
    plugins: [externalizeDepsPlugin()],
    resolve: {
      alias: {
        '@shared': path.resolve(__dirname, 'src/shared'),
      },
    },
    build: {
      rollupOptions: {
        input: {
          index: path.resolve(__dirname, 'src/main/index.ts'),
          'automation-cli': path.resolve(__dirname, 'src/main/automation-cli.ts'),
          'update-restart': path.resolve(__dirname, 'src/main/update-restart.ts'),
        },
        output: {
          entryFileNames: (chunk) => chunk.name === 'update-restart' ? 'update-restart.mjs' : '[name].js',
        },
      },
    },
  },
  preload: {
    plugins: [externalizeDepsPlugin()],
    resolve: {
      alias: {
        '@shared': path.resolve(__dirname, 'src/shared'),
      },
    },
    build: {
      rollupOptions: {
        input: path.resolve(__dirname, 'src/preload/index.ts'),
        output: {
          format: 'cjs',
          entryFileNames: 'index.cjs',
        },
      },
    },
  },
  renderer: {
    root: path.resolve(__dirname, 'src/renderer'),
    plugins: [react()],
    resolve: {
      alias: {
        '@shared': path.resolve(__dirname, 'src/shared'),
      },
    },
    build: {
      rollupOptions: {
        input: path.resolve(__dirname, 'src/renderer/index.html'),
      },
    },
  },
})
