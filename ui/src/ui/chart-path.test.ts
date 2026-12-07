import { assert, test } from 'orca/testing'
import { smoothPath } from './chart-path'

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
