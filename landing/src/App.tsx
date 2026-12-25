import { useEffect } from 'react'
import Nav from './components/Nav'
import Hero from './components/Hero'
import Features from './components/Features'
import AgentMemory from './components/AgentMemory'
import VectorSearch from './components/VectorSearch'
import Developers from './components/Developers'
import Architecture from './components/Architecture'
import Showcase from './components/Showcase'
import Benchmarks from './components/Benchmarks'
import Footer, { FinalCTA } from './components/Footer'

export default function App() {
  // Honour a #hash on first load (content renders after the browser tried).
  useEffect(() => {
    if (!location.hash) return
    const go = () => document.getElementById(decodeURIComponent(location.hash.slice(1)))?.scrollIntoView()
    go()
    document.fonts?.ready.then(go)
  }, [])

  return (
    <>
      <a href="#features" className="sr-only focus:not-sr-only focus:fixed focus:top-3 focus:left-3 focus:z-[60] btn-primary">
        Skip to content
      </a>
      <Nav />
      <main>
        <Hero />
        <Features />
        <AgentMemory />
        <VectorSearch />
        <Developers />
        <Architecture />
        <Showcase />
        <Benchmarks />
        <FinalCTA />
      </main>
      <Footer />
    </>
  )
}
