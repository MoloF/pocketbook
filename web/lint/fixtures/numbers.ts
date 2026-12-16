// A fixture of the lint (lint/fixtures.ts): money made a binary float.
// Every line below is refused.
export const stake = parseFloat('10.10');
export const odds = Number.parseFloat('1.95');
export const payout = Number('19.70');
export const boxed = new Number('0.1');
export const global = globalThis.Number('2.5');
export const parsed = globalThis.parseFloat('3.75');
