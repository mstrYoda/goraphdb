/** @type {import('tailwindcss').Config} */
// Shares the console's tokens (see ui/tailwind.config.js) so the site and
// the product read as one system.
const ink = {
  50: '#f6f7f9', 100: '#eceef2', 200: '#d5d8df', 300: '#b3b8c3', 400: '#9097a4',
  500: '#7a808d', 600: '#5b616d', 700: '#363a43', 800: '#23262d', 850: '#1a1d22',
  900: '#131519', 925: '#0e1013', 950: '#08090b',
}
const brand = {
  50: '#ecfdff', 100: '#cff8fe', 200: '#a5f0fc', 300: '#67e3f9', 400: '#2dd4f0',
  500: '#0fb8d6', 600: '#0a93b4', 700: '#0f7592', 800: '#155e76', 900: '#164e63',
}

export default {
  content: ['./index.html', './src/**/*.{ts,tsx}'],
  theme: {
    extend: {
      colors: { ink, brand },
      fontFamily: {
        sans: ['"Geist Variable"', 'ui-sans-serif', 'system-ui', 'sans-serif'],
        mono: ['"Geist Mono Variable"', 'ui-monospace', 'SFMono-Regular', 'Menlo', 'monospace'],
      },
      maxWidth: { page: '1200px' },
      keyframes: {
        dash: { to: { strokeDashoffset: '-200' } },
        float: { '0%,100%': { transform: 'translateY(0)' }, '50%': { transform: 'translateY(-6px)' } },
        shimmer: { from: { backgroundPosition: '200% 0' }, to: { backgroundPosition: '-200% 0' } },
      },
      animation: {
        dash: 'dash 6s linear infinite',
        float: 'float 6s ease-in-out infinite',
        shimmer: 'shimmer 8s linear infinite',
      },
    },
  },
  plugins: [],
}
