import { describe, expect, it } from 'vitest';
import { parseSafeHighlights } from '../lib/highlights';

describe('parseSafeHighlights', () => {
  it('extracts literal <em> spans into highlighted segments', () => {
    const segments = parseSafeHighlights('FlashCart <em>Headphones</em> Pro <em>Edition</em>');
    expect(segments).toEqual([
      { text: 'FlashCart ', highlighted: false },
      { text: 'Headphones', highlighted: true },
      { text: ' Pro ', highlighted: false },
      { text: 'Edition', highlighted: true },
    ]);
  });

  it('keeps arbitrary HTML and script tags as plain text without executing or stripping safely', () => {
    const xss = '<script>alert(1)</script> <em>Safe</em> <img src=x onerror=alert(2)>';
    const segments = parseSafeHighlights(xss);
    expect(segments).toEqual([
      { text: '<script>alert(1)</script> ', highlighted: false },
      { text: 'Safe', highlighted: true },
      { text: ' <img src=x onerror=alert(2)>', highlighted: false },
    ]);
  });
});
