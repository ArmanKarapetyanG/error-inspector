/** @type {import('tailwindcss').Config} */
export default {
  content: ['./index.html', './src/**/*.{ts,tsx}'],
  theme: {
    extend: {
      colors: {
        canvas: '#f6f5f1',
        panel: '#fffefb',
        input: '#f6f5f1',
        hover: '#f5f1ea',
        selected: '#ffeadf',
        line: '#dad7cf',
        ink: '#292824',
        muted: '#575751',
        faint: '#696860',
        accent: '#ad351c',
        danger: '#a42e25',
        success: '#286545',
        warning: '#845513',
      },
      fontFamily: {
        sans: ['-apple-system', 'BlinkMacSystemFont', 'Segoe UI', 'sans-serif'],
        mono: ['ui-monospace', 'SFMono-Regular', 'Menlo', 'Monaco', 'Consolas', 'monospace'],
      },
    },
  },
  plugins: [],
};
