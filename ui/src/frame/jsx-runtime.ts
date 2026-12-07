// `orca/jsx-runtime` inside the html panel (mapped in src/frame/index.html): what TSX compiles to.
import { createElement, Fragment, type Props } from './dom.ts'
export { Fragment }
export const jsx = (type: unknown, props: Props, key?: string | number) => createElement(type, props, key)
export const jsxs = jsx
export const jsxDEV = jsx
