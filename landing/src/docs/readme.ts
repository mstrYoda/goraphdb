import readme from '../../../README.md?raw'
import { renderMarkdown } from './render'

/**
 * Renders the repository README as the docs page. Keeping the README as the
 * single source means the site never drifts from the code.
 */
export function renderDocs() {
  return renderMarkdown(
    readme
      // The docs page has its own header, so drop the title and the
      // parts that are meant for GitHub.
      .replace(/^# .*\n/, '')
      .replace(/^<!-- github-only -->\n[\s\S]*?<!-- \/github-only -->\n/gm, '')
      // GitHub folds the reference; here the table of contents does that job.
      .replace(/^(<details>|<\/details>|<summary>.*<\/summary>)\n/gm, '')
      // GitHub shows the demo as a GIF; here the video is sharper and smaller.
      .replace(/^!\[([^\]]*)\]\(assets\/agent-memory\.gif\)$/m, '<video controls muted playsinline preload="none" poster="/agent-memory.jpg" aria-label="$1"><source src="/agent-memory.mp4" type="video/mp4"></video>')
      // A text drawing marked `<!-- diagram: name ... -->` becomes an empty slot;
      // Docs.tsx renders the interactive version into it. GitHub shows the text.
      .replace(/^<!-- diagram: ([\w-]+).*-->\n```[^\n]*\n[\s\S]*?\n```$/gm, '<div data-diagram="$1"></div>'),
  )
}
