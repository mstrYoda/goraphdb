import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import { resolve } from 'node:path'

export default defineConfig({
  plugins: [react()],
  // /docs renders the repository README, which lives one level up.
  server: { port: 5180, fs: { allow: ['..'] } },
  build: {
    outDir: 'dist',
    rollupOptions: {
      input: {
        main: resolve(__dirname, 'index.html'),
        docs: resolve(__dirname, 'docs/index.html'),
        blog: resolve(__dirname, 'blog/index.html'),
        'blog-introducing': resolve(__dirname, 'blog/introducing-goraphdb/index.html'),
      },
    },
  },
})
