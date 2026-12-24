import { useEffect, useRef, useState, type ReactNode } from 'react'
import { Pause, Play } from 'lucide-react'

export const reducedMotion = () => window.matchMedia('(prefers-reduced-motion: reduce)').matches

/**
 * Steps through a scenario. Runs by itself while it is on screen, and stops
 * for good as soon as the reader picks a step.
 */
export function usePlayer(count: number, ms: number) {
  const ref = useRef<HTMLDivElement>(null)
  const [step, setStep] = useState(0)
  const [playing, setPlaying] = useState(() => !reducedMotion())
  const [visible, setVisible] = useState(false)

  useEffect(() => {
    const el = ref.current
    if (!el) return
    const io = new IntersectionObserver(([e]) => setVisible(e.isIntersecting), { threshold: 0.35 })
    io.observe(el)
    return () => io.disconnect()
  }, [])

  const running = playing && visible
  useEffect(() => {
    if (!running) return
    const t = setTimeout(() => setStep((s) => (s + 1) % count), ms)
    return () => clearTimeout(t)
  }, [running, step, count, ms])

  return {
    ref,
    step,
    playing,
    running,
    ms,
    toggle: () => setPlaying((p) => !p),
    pick: (s: number) => {
      setPlaying(false)
      setStep(s)
    },
    restart: () => setStep(0),
  }
}

type Player = ReturnType<typeof usePlayer>

/** Panel with scenario tabs on top, the drawing, and caption + steps below. */
export function DiagramFrame<T extends { id: string; label: string }>({
  label,
  scenarios,
  active,
  onScenario,
  player,
  steps,
  children,
}: {
  label: string
  scenarios: T[]
  active: string
  onScenario: (id: string) => void
  player: Player
  steps: { title: string; text: string }[]
  children: ReactNode
}) {
  const { step, playing, running } = player
  return (
    <figure ref={player.ref} aria-label={label} className="panel my-7 overflow-hidden leading-normal">
      <div className="flex items-center gap-1 h-12 px-2 border-b border-white/[0.06] bg-ink-925/60 overflow-x-auto">
        {scenarios.map((s) => (
          <button
            key={s.id}
            type="button"
            aria-pressed={active === s.id}
            onClick={() => onScenario(s.id)}
            className={`h-8 px-2.5 sm:px-3 whitespace-nowrap rounded-lg text-[13px] font-medium transition-colors ${
              active === s.id ? 'bg-white/[0.07] text-white' : 'text-ink-400 hover:text-ink-100'
            }`}
          >
            {s.label}
          </button>
        ))}
      </div>

      {children}

      <figcaption className="border-t border-white/[0.06] bg-ink-925/60 p-4 sm:px-5">
        <div className="flex items-center gap-3">
          <button
            type="button"
            onClick={player.toggle}
            aria-label={playing ? 'Pause animation' : 'Play animation'}
            className="grid place-items-center w-9 h-9 flex-shrink-0 rounded-full border border-white/10 bg-white/[0.04] text-ink-100 hover:bg-white/[0.09] transition-colors"
          >
            {playing ? <Pause className="w-3.5 h-3.5" /> : <Play className="w-3.5 h-3.5 translate-x-px" />}
          </button>
          <div className="flex flex-1">
            {steps.map((s, i) => (
              <button
                key={i}
                type="button"
                onClick={() => player.pick(i)}
                aria-label={`Step ${i + 1}: ${s.title}`}
                aria-current={i === step ? 'step' : undefined}
                className="group flex-1 h-9 px-[3px] flex items-center"
              >
                <span className="block w-full h-1 rounded-full bg-white/[0.1] group-hover:bg-white/25 overflow-hidden transition-colors">
                  <span
                    key={`${active}-${step}-${running}`}
                    className={`block h-full rounded-full bg-brand-400 ${i > step ? 'w-0' : 'w-full'}`}
                    style={i === step && running ? { animation: `stepfill ${player.ms}ms linear` } : undefined}
                  />
                </span>
              </button>
            ))}
          </div>
          <span className="font-mono text-[11.5px] text-ink-500 tabular-nums">
            {step + 1}/{steps.length}
          </span>
        </div>
        {/* All captions share one grid cell, so the height never jumps. */}
        <div className="mt-3 grid" aria-live={playing ? 'off' : 'polite'}>
          {steps.map((s, i) => (
            <div
              key={`${active}-${i}`}
              aria-hidden={i !== step}
              className={`[grid-area:1/1] transition-opacity duration-300 ${i === step ? 'opacity-100' : 'opacity-0 pointer-events-none'}`}
            >
              <div className="text-[14.5px] font-medium text-white">{s.title}</div>
              <p className="mt-1 text-[13.5px] leading-relaxed text-ink-400">{s.text}</p>
            </div>
          ))}
        </div>
      </figcaption>
    </figure>
  )
}
