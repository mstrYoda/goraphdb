import introducing from './introducing-goraphdb.md?raw'

export type Post = { slug: string; title: string; summary: string; date: string; iso: string; minutes: number; source: string }

/** Newest first. Every post also needs blog/<slug>/index.html and an entry in vite.config.ts. */
export const posts: Post[] = [
  {
    slug: 'introducing-goraphdb',
    title: 'A graph database that remembers for your AI agents',
    summary: 'How GoraphDB stores what an agent learns, how it compares with Neo4j and Apache AGE, and the five changes that made it fast.',
    date: 'January 1, 2027',
    iso: '2027-01-01',
    minutes: 8,
    source: introducing,
  },
]
