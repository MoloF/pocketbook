// A fixture of the lint (lint/fixtures.ts): a component that writes its
// colours in code instead of taking the tokens. Every colour is refused.
export function Painted({ hot }: { hot: boolean }) {
  return (
    <div style={{ color: '#5EE0B5', background: 'rgb(13, 15, 18)' }}>
      <span style={{ borderColor: `${hot ? '#fff' : 'transparent'}` }}>odds</span>
      <span style={{ outlineColor: `hsla(0, 0%, 0%, ${hot ? 1 : 0})` }}>line</span>
      <span style={{ color: 'rgba(0, 0, 0, 0.5)', background: 'hsl(0 0% 0%)', borderColor: '#5EE0B5CC' }}>live</span>
      <span style={{ color: '#fffa' }}>slip</span>
    </div>
  );
}
