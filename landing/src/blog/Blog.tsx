import { useMemo } from 'react'
import { ArrowLeft, ArrowRight, Github } from 'lucide-react'
import Nav from '../components/Nav'
import Footer from '../components/Footer'
import { renderMarkdown, useCopyButtons } from '../docs/render'
import { GITHUB } from '../site'
import { posts, type Post } from './posts'

const Meta = ({ post }: { post: Post }) => (
  <p className="font-mono text-[12.5px] text-ink-500">
    <time dateTime={post.iso}>{post.date}</time> · {post.minutes} min read
  </p>
)

function Article({ post }: { post: Post }) {
  const content = useMemo(() => ({ __html: renderMarkdown(post.source).html }), [post])
  const ref = useCopyButtons()
  return (
    <main className="relative mx-auto max-w-[760px] px-5 sm:px-8 pt-28 sm:pt-32 pb-24">
      <a href="/blog" className="inline-flex items-center gap-1.5 text-[14px] text-ink-400 hover:text-white transition-colors">
        <ArrowLeft className="w-3.5 h-3.5" /> Blog
      </a>
      <header className="mt-8 pb-10 border-b border-white/[0.06]">
        <h1 className="text-[38px] sm:text-[54px] leading-[1.05] font-semibold tracking-[-0.04em] text-white">{post.title}</h1>
        <p className="mt-5 text-[18px] leading-relaxed text-ink-400">{post.summary}</p>
        <div className="mt-6"><Meta post={post} /></div>
      </header>
      <article ref={ref} className="doc post mt-10" dangerouslySetInnerHTML={content} />
      <div className="mt-14 flex flex-wrap gap-3">
        <a href="/docs#ai-agents-mcp" className="btn-primary h-11 px-5">Set up agent memory <ArrowRight className="w-4 h-4" /></a>
        <a href={GITHUB} className="btn-secondary h-11 px-5"><Github className="w-4 h-4" /> GitHub</a>
      </div>
    </main>
  )
}

function List() {
  return (
    <main className="relative mx-auto max-w-[760px] px-5 sm:px-8 pt-28 sm:pt-32 pb-24 min-h-[70vh]">
      <h1 className="text-[40px] sm:text-[52px] leading-[1.05] font-semibold tracking-[-0.04em] text-white">Blog</h1>
      <ul className="mt-10 border-t border-white/[0.06]">
        {posts.map((p) => (
          <li key={p.slug} className="border-b border-white/[0.06]">
            <a href={`/blog/${p.slug}`} className="group block py-8">
              <Meta post={p} />
              <h2 className="mt-3 text-[24px] leading-snug font-semibold tracking-[-0.02em] text-white group-hover:text-brand-200 transition-colors">{p.title}</h2>
              <p className="mt-2 text-[16px] leading-relaxed text-ink-400">{p.summary}</p>
            </a>
          </li>
        ))}
      </ul>
    </main>
  )
}

export default function Blog({ slug }: { slug?: string }) {
  const post = posts.find((p) => p.slug === slug)
  return (
    <>
      <Nav />
      <div className="relative">
        <div aria-hidden="true" className="absolute inset-x-0 top-0 h-80 grid-bg [mask-image:radial-gradient(60%_100%_at_50%_0%,black,transparent)]" />
        {post ? <Article post={post} /> : <List />}
      </div>
      <Footer />
    </>
  )
}
