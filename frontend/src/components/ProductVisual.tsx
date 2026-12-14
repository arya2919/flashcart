import type { CSSProperties } from 'react';

interface ProductVisualProps {
  sku: string;
  name: string;
  categoryName?: string;
  compact?: boolean;
}

interface ThemeSpec {
  bg: string;
  accent: string;
  icon: 'audio' | 'keyboard' | 'display' | 'power' | 'default';
}

function resolveTheme(sku: string, name: string): ThemeSpec {
  const key = `${sku} ${name}`.toUpperCase();
  if (key.includes('AUD') || key.includes('HEADPHONE') || key.includes('EARBUD') || key.includes('SPEAKER')) {
    return { bg: 'linear-gradient(135deg, #eef2ff 0%, #e0e7ff 100%)', accent: '#4f46e5', icon: 'audio' };
  }
  if (key.includes('KEY') || key.includes('MOUSE') || key.includes('KEYBOARD')) {
    return { bg: 'linear-gradient(135deg, #f0f9ff 0%, #e0f2fe 100%)', accent: '#0284c7', icon: 'keyboard' };
  }
  if (key.includes('MON') || key.includes('DISPLAY') || key.includes('MONITOR') || key.includes('OLED')) {
    return { bg: 'linear-gradient(135deg, #f5f3ff 0%, #ede9fe 100%)', accent: '#7c3aed', icon: 'display' };
  }
  if (key.includes('WRK') || key.includes('DOCK') || key.includes('CHARGER') || key.includes('ARM')) {
    return { bg: 'linear-gradient(135deg, #ecfdf5 0%, #d1fae5 100%)', accent: '#059669', icon: 'power' };
  }
  return { bg: 'linear-gradient(135deg, #f1f5f9 0%, #e2e8f0 100%)', accent: '#475569', icon: 'default' };
}

export function ProductVisual({ sku, name, categoryName, compact = false }: ProductVisualProps) {
  const theme = resolveTheme(sku, name);
  const wrapStyle: CSSProperties = {
    background: theme.bg,
    aspectRatio: compact ? '16 / 10' : '4 / 3',
    borderRadius: '12px',
    display: 'flex',
    flexDirection: 'column',
    alignItems: 'center',
    justifyContent: 'center',
    position: 'relative',
    overflow: 'hidden',
    padding: '1rem',
  };

  return (
    <div style={wrapStyle} aria-hidden="true">
      <svg
        width={compact ? 56 : 72}
        height={compact ? 56 : 72}
        viewBox="0 0 64 64"
        fill="none"
        xmlns="http://www.w3.org/2000/svg"
      >
        {theme.icon === 'audio' && (
          <>
            <path
              d="M14 34v-4a18 18 0 0 1 36 0v4"
              stroke={theme.accent}
              strokeWidth="4"
              strokeLinecap="round"
            />
            <rect x="10" y="32" width="10" height="18" rx="5" fill={theme.accent} />
            <rect x="44" y="32" width="10" height="18" rx="5" fill={theme.accent} />
          </>
        )}
        {theme.icon === 'keyboard' && (
          <>
            <rect x="6" y="18" width="52" height="28" rx="6" stroke={theme.accent} strokeWidth="3.5" fill="#fff" />
            <rect x="12" y="24" width="6" height="5" rx="1.5" fill={theme.accent} />
            <rect x="21" y="24" width="6" height="5" rx="1.5" fill={theme.accent} />
            <rect x="30" y="24" width="6" height="5" rx="1.5" fill={theme.accent} />
            <rect x="39" y="24" width="6" height="5" rx="1.5" fill={theme.accent} />
            <rect x="48" y="24" width="4" height="5" rx="1.5" fill={theme.accent} />
            <rect x="18" y="34" width="28" height="5" rx="2" fill={theme.accent} opacity="0.7" />
          </>
        )}
        {theme.icon === 'display' && (
          <>
            <rect x="8" y="12" width="48" height="32" rx="4" stroke={theme.accent} strokeWidth="3.5" fill="#fff" />
            <path d="M24 52h16M32 44v8" stroke={theme.accent} strokeWidth="3.5" strokeLinecap="round" />
            <rect x="14" y="18" width="20" height="12" rx="2" fill={theme.accent} opacity="0.2" />
            <rect x="38" y="18" width="12" height="20" rx="2" fill={theme.accent} opacity="0.35" />
          </>
        )}
        {theme.icon === 'power' && (
          <>
            <rect x="12" y="14" width="40" height="36" rx="8" stroke={theme.accent} strokeWidth="3.5" fill="#fff" />
            <path d="M34 22l-8 11h7l-2 9 9-12h-7l1-8z" fill={theme.accent} />
          </>
        )}
        {theme.icon === 'default' && (
          <>
            <rect x="12" y="12" width="40" height="40" rx="10" stroke={theme.accent} strokeWidth="3.5" fill="#fff" />
            <circle cx="32" cy="32" r="10" fill={theme.accent} opacity="0.25" />
            <circle cx="32" cy="32" r="4" fill={theme.accent} />
          </>
        )}
      </svg>
      <span
        style={{
          position: 'absolute',
          bottom: '8px',
          right: '10px',
          fontSize: '0.68rem',
          fontWeight: 700,
          letterSpacing: '0.04em',
          color: theme.accent,
          opacity: 0.85,
        }}
      >
        {categoryName || sku}
      </span>
    </div>
  );
}
