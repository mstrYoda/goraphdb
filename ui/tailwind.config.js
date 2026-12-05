/** @type {import('tailwindcss').Config} */

// Design tokens for the GoraphDB console.
//
// `slate` is remapped to a cool, near-black neutral scale and `blue` to the
// brand cyan, so every existing utility (bg-slate-900, text-blue-400, …)
// picks up the new theme without per-page churn.
const neutral = {
  50: '#f6f7f9',
  100: '#eceef2',
  200: '#d5d8df',
  300: '#b3b8c3',
  400: '#9097a4',
  500: '#7a808d', // ≥4.5:1 on 950 — safe for secondary text
  600: '#5b616d',
  700: '#363a43',
  800: '#23262d',
  850: '#1a1d22',
  900: '#131519',
  925: '#0e1013',
  950: '#08090b',
}

const brand = {
  50: '#ecfdff',
  100: '#cff8fe',
  200: '#a5f0fc',
  300: '#67e3f9',
  400: '#2dd4f0',
  500: '#0fb8d6',
  600: '#0a93b4',
  700: '#0f7592',
  800: '#155e76',
  900: '#164e63',
  950: '#083344',
}

export default {
  content: ['./index.html', './src/**/*.{js,ts,jsx,tsx}'],
  theme: {
    extend: {
      colors: {
        slate: neutral,
        blue: brand,
        brand,
        violet: {
          300: '#c4b5fd',
          400: '#a78bfa',
          500: '#8b5cf6',
        },
      },
      fontFamily: {
        sans: ['"Geist Variable"', 'ui-sans-serif', 'system-ui', 'sans-serif'],
        mono: ['"Geist Mono Variable"', 'ui-monospace', 'SFMono-Regular', 'Menlo', 'monospace'],
      },
      boxShadow: {
        card: '0 0 0 1px rgb(255 255 255 / 0.04) inset, 0 1px 2px rgb(0 0 0 / 0.4)',
        glow: '0 0 0 1px rgb(45 212 240 / 0.25), 0 0 24px -4px rgb(45 212 240 / 0.35)',
      },
      keyframes: {
        'fade-up': {
          from: { opacity: '0', transform: 'translateY(4px)' },
          to: { opacity: '1', transform: 'translateY(0)' },
        },
        pulse_dot: {
          '0%, 100%': { opacity: '1' },
          '50%': { opacity: '0.35' },
        },
      },
      animation: {
        'fade-up': 'fade-up 220ms cubic-bezier(0.2, 0.8, 0.2, 1) both',
        'pulse-dot': 'pulse_dot 2s ease-in-out infinite',
      },
    },
  },
  plugins: [],
}
