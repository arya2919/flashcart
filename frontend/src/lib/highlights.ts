export interface HighlightSegment {
  text: string;
  highlighted: boolean;
}

/**
 * Parses ONLY literal `<em>...</em>` tags from Elasticsearch highlight snippets into
 * plain-text React segments. Never interprets arbitrary HTML; any `<script>`, `<img ...>`,
 * or malformed tags remain literal escaped text when rendered by React.
 */
export function parseSafeHighlights(snippet: string): HighlightSegment[] {
  if (!snippet) {
    return [];
  }

  const segments: HighlightSegment[] = [];
  const tokenRegex = /<em>([\s\S]*?)<\/em>/g;
  let lastIndex = 0;
  let match: RegExpExecArray | null;

  while ((match = tokenRegex.exec(snippet)) !== null) {
    if (match.index > lastIndex) {
      segments.push({
        text: snippet.slice(lastIndex, match.index),
        highlighted: false,
      });
    }
    const inner = match[1] ?? '';
    if (inner.length > 0) {
      segments.push({
        text: inner,
        highlighted: true,
      });
    }
    lastIndex = tokenRegex.lastIndex;
  }

  if (lastIndex < snippet.length) {
    segments.push({
      text: snippet.slice(lastIndex),
      highlighted: false,
    });
  }

  return segments;
}
