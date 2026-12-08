import { assert, test } from 'orca/testing'
import { niceChartScale, smoothPath } from './chart-path'

test('smooth paths are empty without samples', () => {
  assert.deepEqual(smoothPath([], 60, 20), { line: '', area: '' })
})

test('a single sample spans the chart horizontally', () => {
  const path = smoothPath([12], 60, 20)
  assert.equal(path.line, 'M 0 10 C 20 10 40 10 60 10')
  assert.equal(path.area, path.line + ' L 60 20 L 0 20 Z')
})

test('flat readings produce a level line', () => {
  assert.equal(smoothPath([6, 6, 6], 60, 20).line, 'M 0 10 C 10 10 20 10 30 10 C 40 10 50 10 60 10')
})

test('explicit shared bounds scale samples consistently', () => {
  assert.equal(smoothPath([2, 8], 60, 30, { min: 0, max: 10 }).line, 'M 0 24 C 20 18 40 12 60 6')
})

test('cubic control points stay within each interval at a turning point', () => {
  assert.equal(smoothPath([0, 10, 0], 60, 30).line, 'M 0 30 C 10 20 20 0 30 0 C 40 0 50 20 60 30')
})

test('nearly flat values use round ticks and a comfortable range', () => {
  assert.deepEqual(niceChartScale([70.2,70.56,70.92]), {min:60,max:80,ticks:[80,70,60]})
  assert.equal(smoothPath([70,70],60,20,niceChartScale([70,70])).line, 'M 0 10 C 20 10 40 10 60 10')
})

test('nice scale covers varying, zero and small metrics', () => {
  for (const values of [[0,0], [], [.1,.2], [1,2], [63,81], [97,112], [1000,1001]]) {
    const {min,max,ticks} = niceChartScale(values)
    assert.ok(min >= 0)
    assert.ok(max > min)
    assert.ok(values.every(v=>v>=min && v<=max))
    assert.equal(ticks[0]-ticks[1],ticks[1]-ticks[2])
    const step = ticks[0]-ticks[1]
    assert.ok([1,2,5].includes(step/10**Math.floor(Math.log10(step))))
  }
})
