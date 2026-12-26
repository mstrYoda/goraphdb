import { ArrowRight } from 'lucide-react'
import Reveal from './Reveal'
import CodeTabs, { type CodeTab } from './CodeTabs'

const tabs: CodeTab[] = [
  {
    id: 'search',
    label: 'Search',
    file: 'search.cypher',
    lang: 'cypher',
    code: `MATCH (u:User {id: 1})-[:HAS]->(m:Memory)
RETURN m.text AS text,
  vector.similarity.cosine(m.embedding, $q) AS score
ORDER BY score DESC LIMIT 3`,
  },
  {
    id: 'hybrid',
    label: 'Hybrid',
    file: 'hybrid.cypher',
    lang: 'cypher',
    code: `// Exact words and meaning, in one ranking
MATCH (u:User {id: 1})-[:HAS]->(m:Memory)
RETURN m.text AS text,
  search.hybrid(m.text, $words, m.embedding, $q) AS score
ORDER BY score DESC LIMIT 3`,
  },
  {
    id: 'store',
    label: 'Store',
    file: 'store.cypher',
    lang: 'cypher',
    code: `CREATE (u:User {id: 1}),
  (u)-[:HAS]->(:Memory {text: "Prefers green tea",
                        embedding: vector([0.9, 0.1, 0.2])}),
  (u)-[:HAS]->(:Memory {text: "Orders coffee at 9",
                        embedding: vector([0.8, 0.4, 0.1])}),
  (u)-[:HAS]->(:Memory {text: "Lives in Istanbul",
                        embedding: vector([0.1, 0.9, 0.3])})`,
  },
  {
    id: 'go',
    label: 'Go',
    file: 'main.go',
    lang: 'go',
    code: `// embed() is your model: text in, []float32 out
id, _ := db.AddNodeWithLabels([]string{"Memory"},
    graphdb.Props{"text": "Prefers green tea"})
db.SetVector(ctx, id, "embedding", embed("Prefers green tea"))

hits, err := db.VectorSearch(ctx, graphdb.VectorSearchOptions{
    Property: "embedding",
    Vector:   embed("What does Ada drink?"),
    K:        3,
    Label:    "Memory",
})
if err != nil {
    log.Fatal(err)
}
for _, hit := range hits {
    fmt.Println(hit.Score, hit.Node.Props["text"])
}`,
  },
  {
    id: 'http',
    label: 'HTTP',
    file: 'terminal',
    lang: 'bash',
    code: `# Same endpoint as every other query
QUERY='MATCH (u:User {id: 1})-[:HAS]->(m:Memory)
RETURN m.text AS text,
  vector.similarity.cosine(m.embedding, $q) AS score
ORDER BY score DESC LIMIT 3'

jq -n --arg query "$QUERY" \\
  '{$query, params: {q: [0.9, 0.2, 0.1]}}' |
  curl -s localhost:7474/api/cypher -d @-`,
  },
]

// What the example above returns for q = [0.9, 0.2, 0.1].
const results: [string, number][] = [
  ['Prefers green tea', 0.994],
  ['Orders coffee at 9', 0.985],
  ['Lives in Istanbul', 0.67],
]

const speed = [
  ['0.7 ms', '1,000 memories of one user'],
  ['2.3 ms', '100k vectors, whole label'],
]

export default function VectorSearch() {
  return (
    <section id="vector-search" className="relative py-28 sm:py-36 border-t border-white/[0.06]">
      <div className="container-page grid lg:grid-cols-[minmax(0,5fr)_minmax(0,7fr)] gap-14 items-start">
        <Reveal>
          <h2 className="h2">
            Vector search that <span className="text-gradient">knows the graph</span>.
          </h2>
          <p className="lede mt-5">
            Keep embeddings next to the relationships they belong to. Follow the graph to one user, project
            or topic, then rank only those nodes by similarity, in a single Cypher query.
          </p>
          <p className="mt-5 text-[14.5px] leading-relaxed text-ink-400">
            Results are exact: every candidate is compared, so any filter works and there is no index to tune.
            Vectors are replicated through Raft like every other write. Bring embeddings from any model, and add keyword ranking for names and error codes that vectors miss.
          </p>

          <dl className="mt-9 grid grid-cols-2 gap-3">
            {speed.map(([v, l]) => (
              <div key={l} className="flex flex-col-reverse justify-end rounded-2xl border border-white/[0.06] bg-white/[0.015] p-5">
                <dt className="mt-1 text-[13px] text-ink-500">{l}</dt>
                <dd className="text-[24px] font-semibold tracking-tight text-white">{v}</dd>
              </div>
            ))}
          </dl>
          <p className="mt-3 text-[12.5px] leading-relaxed text-ink-500">
            Top 10 with 384 dimensions, one query at a time on an Apple M4 Pro, data in memory.
          </p>

          <a href="/docs#vector-search" className="mt-7 inline-flex items-center gap-1.5 text-[14.5px] font-medium text-brand-300 hover:text-brand-200 transition-colors">
            More examples in the docs <ArrowRight className="w-3.5 h-3.5" />
          </a>
        </Reveal>

        <Reveal delay={100} className="min-w-0">
          <CodeTabs tabs={tabs} label="Vector search examples" height="" />

          <div className="panel mt-4 p-5 sm:p-6">
            <div className="font-mono text-[11.5px] text-ink-500">Result of Search for $q = [0.9, 0.2, 0.1]</div>
            <ol className="mt-4 space-y-3.5">
              {results.map(([text, score]) => (
                <li key={text}>
                  <div className="flex items-baseline justify-between gap-4 text-[13.5px]">
                    <span className="text-ink-100">{text}</span>
                    <span className="font-mono text-[12.5px] text-brand-200">{score.toFixed(3)}</span>
                  </div>
                  <div aria-hidden="true" className="mt-1.5 h-1 rounded-full bg-white/[0.06]">
                    <div className="h-full rounded-full bg-gradient-to-r from-brand-400 to-violet-400" style={{ width: `${score * 100}%` }} />
                  </div>
                </li>
              ))}
            </ol>
          </div>
        </Reveal>
      </div>
    </section>
  )
}
