/** @type {import('tailwindcss').Config} */
export default {
  content: ["./index.html", "./src/**/*.{ts,tsx}"],
  theme: {
    extend: {
      colors: {
        ink: {
          outer: "#121416",
          canvas: "#16181A",
          card: "#1F2225",
          line: "#2E3338",
          lineStrong: "#3F464D",
          shadow: "#0B0D0E",
        },
        sage: {
          DEFAULT: "#52A68E",
          hover: "#3D8B75",
          deep: "#2F7361",
          soft: "#C3ECE0",
        },
        paper: "#FFF8E7",
        text: {
          primary: "#ECEDEE",
          secondary: "#9BA1A6",
        },
        danger: "#E05A5A",
        amber: "#D99B26",
      },
      fontFamily: {
        sans: [
          "Cairo",
          "Segoe UI",
          "Microsoft YaHei UI",
          "Yu Gothic UI",
          "Malgun Gothic",
          "Nirmala UI",
          "Noto Sans",
          "system-ui",
          "sans-serif",
        ],
        mono: ["JetBrains Mono", "Consolas", "monospace"],
      },
      borderRadius: {
        sketch: "18px 14px 20px 16px / 15px 19px 14px 18px",
        sketchSm: "10px 8px 11px 9px / 9px 11px 8px 10px",
      },
      boxShadow: {
        ink: "3px 3px 0px #0B0D0E",
        inkPressed: "1px 1px 0px #0B0D0E",
        inkSoft: "2px 2px 0px #0B0D0E",
      },
    },
  },
  plugins: [],
};
