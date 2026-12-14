import { parseSafeHighlights } from '../lib/highlights';

interface HighlightTextProps {
  snippet?: string | null;
  fallback: string;
}

export function HighlightText({ snippet, fallback }: HighlightTextProps) {
  if (!snippet) {
    return <>{fallback}</>;
  }
  const segments = parseSafeHighlights(snippet);
  if (segments.length === 0) {
    return <>{fallback}</>;
  }
  return (
    <>
      {segments.map((seg, idx) =>
        seg.highlighted ? <mark key={idx}>{seg.text}</mark> : <span key={idx}>{seg.text}</span>,
      )}
    </>
  );
}
