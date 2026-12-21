import { correlate } from './fixture.mjs'
import { lifecycle, inputs, resources, policies } from './core.mjs'
import { idempotency, concurrency } from './concurrency.mjs'
import { browserCases } from './browser.mjs'

for (const suite of [lifecycle, inputs, resources, policies, idempotency, concurrency, browserCases]) {
  console.log(`Running ${suite.name}`)
  await suite()
}
correlate()
