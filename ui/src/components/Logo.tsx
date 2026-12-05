/** GoraphDB logomark: three connected vertices on a brand-gradient tile. */
export default function Logo({ size = 28 }: { size?: number }) {
  return (
    <svg width={size} height={size} viewBox="0 0 32 32" fill="none" aria-hidden="true">
      <defs>
        <linearGradient id="gdb-g" x1="0" y1="0" x2="32" y2="32" gradientUnits="userSpaceOnUse">
          <stop stopColor="#2dd4f0" />
          <stop offset="1" stopColor="#8b5cf6" />
        </linearGradient>
      </defs>
      <rect width="32" height="32" rx="8" fill="url(#gdb-g)" />
      <path d="M10 21.5 16 9.5l6 12M10 21.5h12" stroke="#08090b" strokeWidth="2" strokeLinejoin="round" opacity=".55" />
      <circle cx="16" cy="9.5" r="3" fill="#08090b" />
      <circle cx="10" cy="21.5" r="3" fill="#08090b" />
      <circle cx="22" cy="21.5" r="3" fill="#08090b" />
    </svg>
  )
}
