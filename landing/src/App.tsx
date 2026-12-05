import Nav from './components/Nav'
import Hero from './components/Hero'
import Features from './components/Features'
import Developers from './components/Developers'
import Architecture from './components/Architecture'
import Showcase from './components/Showcase'
import Performance from './components/Performance'
import Footer, { FinalCTA } from './components/Footer'

export default function App() {
  return (
    <>
      <a href="#features" className="sr-only focus:not-sr-only focus:fixed focus:top-3 focus:left-3 focus:z-[60] btn-primary">
        Skip to content
      </a>
      <Nav />
      <main>
        <Hero />
        <Features />
        <Developers />
        <Architecture />
        <Showcase />
        <Performance />
        <FinalCTA />
      </main>
      <Footer />
    </>
  )
}
