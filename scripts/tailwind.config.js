// Used by scripts/build-css.sh to generate templates/app.css.
//
// Colors resolve to the CSS variables at the top of templates/index.html, so
// one set of utility classes serves both the light and the dark theme.
const v = name => `color-mix(in srgb, var(--${name}) calc(<alpha-value> * 100%), transparent)`;
const shades = (color, list) => Object.fromEntries(list.map(n => [n, v(`${color}-${n}`)]));

module.exports = {
  content: ['templates/index.html'],
  theme: {
    extend: {
      colors: {
        mg: {DEFAULT: v('mg'), dim: v('mg-bg'), dark: v('mg-dark'), on: v('on-mg')},
        panel: {DEFAULT: v('panel'), border: v('border'), inner: v('inner'), hover: v('hover')},
        gray: shades('gray', [100, 200, 300, 400, 500, 600, 700]),
        red: shades('red', [200, 300, 400, 500, 800, 900]),
        yellow: shades('yellow', [200, 300, 400, 800, 900]),
        green: shades('green', [400, 900]),
        blue: shades('blue', [400, 900]),
        indigo: shades('indigo', [900, 950]),
      },
      borderColor: {DEFAULT: 'var(--border)'},
      fontFamily: {mono: ['var(--mono)']},
    },
  },
};
