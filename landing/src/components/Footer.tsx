import { ArrowRight, Github } from 'lucide-react'
import Logo from './Logo'
import Reveal from './Reveal'
import CopyButton from './CopyButton'
import { GITHUB, GO_GET } from '../site'

export function FinalCTA() {
  return (
    <section className="relative py-24 sm:py-32 border-t border-white/[0.06]">
      <div className="container-page">
        <Reveal className="relative overflow-hidden rounded-3xl border border-white/10 px-6 py-16 sm:px-16 sm:py-20 text-center">
          <div aria-hidden="true" className="absolute inset-0 bg-[radial-gradient(60%_80%_at_20%_0%,rgba(45,212,240,0.20),transparent),radial-gradient(60%_80%_at_80%_100%,rgba(139,92,246,0.22),transparent)]" />
          <div aria-hidden="true" className="absolute inset-0 grid-bg opacity-50 [mask-image:radial-gradient(70%_70%_at_50%_50%,black,transparent)]" />
          <div className="relative">
            <h2 className="mx-auto max-w-2xl text-[36px] sm:text-[52px] leading-[1.03] font-semibold tracking-[-0.04em] text-white">
              Start building with one line.
            </h2>
            <p className="mx-auto mt-5 max-w-xl text-[17px] text-ink-300">
              Open source under Apache 2.0. Embed it today, cluster it tomorrow.
            </p>
            <div className="mt-9 flex flex-col sm:flex-row items-center justify-center gap-3">
              <div className="flex items-center max-w-full min-w-0 h-11 pl-4 pr-1.5 rounded-full border border-white/15 bg-ink-950/70 font-mono text-[12.5px] sm:text-[13.5px] text-ink-200">
                <span className="text-brand-400 mr-2 select-none">$</span>
                <span className="truncate">{GO_GET}</span>
                <CopyButton text={GO_GET} className="ml-2" />
              </div>
              <a href="/docs" className="btn-primary h-11 px-5">
                Read the docs <ArrowRight className="w-4 h-4" />
              </a>
            </div>
          </div>
        </Reveal>
      </div>
    </section>
  )
}

const cols = [
  {
    title: 'Product',
    links: [
      ['Features', '/#features'],
      ['Agent memory', '/#agents'],
      ['Vector search', '/#vector-search'],
      ['Architecture', '/#architecture'],
      ['Console', '/#console'],
      ['Benchmarks', '/#benchmarks'],
    ],
  },
  {
    title: 'Developers',
    links: [
      ['Documentation', '/docs'],
      ['Blog', '/blog'],
      ['Quick start', '/docs#quick-start'],
      ['Examples', `${GITHUB}/tree/main/examples`],
      ['Raft design doc', `${GITHUB}/blob/main/docs/design/0001-raft-replicated-writes.md`],
    ],
  },
  {
    title: 'Project',
    links: [
      ['GitHub', GITHUB],
      ['Issues', `${GITHUB}/issues`],
      ['Roadmap', `${GITHUB}#roadmap`],
      ['License (Apache 2.0)', `${GITHUB}/blob/main/LICENSE`],
    ],
  },
]

export default function Footer() {
  return (
    <footer className="border-t border-white/[0.06]">
      <div className="container-page py-14 grid gap-10 md:grid-cols-[1.4fr_repeat(3,1fr)]">
        <div>
          <a href="/" className="flex items-center gap-2.5">
            <Logo size={24} />
            <span className="text-[15px] font-semibold tracking-tight text-white">GoraphDB</span>
          </a>
          <p className="mt-4 max-w-xs text-[14px] text-ink-500 leading-relaxed">
            An embeddable, Raft-replicated graph database written in Go.
          </p>
          <a href={GITHUB} className="mt-5 inline-flex items-center gap-2 text-[13px] text-ink-400 hover:text-white transition-colors">
            <Github className="w-4 h-4" /> mstrYoda/goraphdb
          </a>
        </div>
        {cols.map((c) => (
          <div key={c.title}>
            <div className="text-[13px] font-medium text-ink-200">{c.title}</div>
            <ul className="mt-4 space-y-2.5">
              {c.links.map(([l, h]) => (
                <li key={l}>
                  <a href={h} className="text-[14px] text-ink-500 hover:text-white transition-colors">
                    {l}
                  </a>
                </li>
              ))}
            </ul>
          </div>
        ))}
      </div>
      <div className="container-page py-6 border-t border-white/[0.06] flex flex-col sm:flex-row gap-2 justify-between text-[12.5px] text-ink-600">
        <span>© {new Date().getFullYear()} GoraphDB contributors. Apache License 2.0.</span>
        <span className="font-mono">built with Go · bbolt · hashicorp/raft</span>
      </div>
    </footer>
  )
}
