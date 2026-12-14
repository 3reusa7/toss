/**
 * One global ink filter + pencil hatch patterns.
 * Applied to decorative borders and icons only — never to text or numbers.
 */
export function SketchFilterDefs() {
  return (
    <svg width="0" height="0" aria-hidden className="pointer-events-none absolute">
      <defs>
        <filter id="toss-ink-wobble" x="-8%" y="-8%" width="116%" height="116%">
          <feTurbulence
            type="fractalNoise"
            baseFrequency="0.035"
            numOctaves="2"
            seed="7"
            result="noise"
          />
          <feDisplacementMap
            in="SourceGraphic"
            in2="noise"
            scale="1.15"
            xChannelSelector="R"
            yChannelSelector="G"
          />
        </filter>

        <pattern
          id="toss-hatch"
          width="9"
          height="9"
          patternUnits="userSpaceOnUse"
          patternTransform="rotate(35)"
        >
          <line
            x1="0"
            y1="0"
            x2="0"
            y2="9"
            stroke="#C3ECE0"
            strokeWidth="1.6"
            strokeLinecap="round"
            opacity="0.7"
          />
        </pattern>

        <pattern
          id="toss-hatch-amber"
          width="9"
          height="9"
          patternUnits="userSpaceOnUse"
          patternTransform="rotate(35)"
        >
          <line
            x1="0"
            y1="0"
            x2="0"
            y2="9"
            stroke="#D99B26"
            strokeWidth="1.6"
            strokeLinecap="round"
            opacity="0.75"
          />
        </pattern>
      </defs>
    </svg>
  );
}
