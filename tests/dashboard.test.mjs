/** Execute the embedded dashboard against a minimal DOM and HTTP boundary. */
import assert from 'node:assert/strict'
import { readFile } from 'node:fs/promises'
import { test } from 'node:test'
import vm from 'node:vm'

class Element {
  children = []
  textContent = ''
  value = ''
  dataset = {}
  listeners = new Map()

  appendChild(child) {
    this.children.push(child)
  }

  replaceChildren(...children) {
    this.children = children
  }

  addEventListener(name, callback) {
    this.listeners.set(name, callback)
  }

  set innerHTML(value) {
    throw new Error('Unsafe markup sink was used: ' + value)
  }

  async fire(name) {
    await this.listeners.get(name)?.({ preventDefault() {} })
  }
}

async function settle() {
  for (let i = 0; i < 4; i += 1) {
    await new Promise(resolve => setImmediate(resolve))
  }
}

async function dashboard(fetcher, savedToken = '') {
  const html = await readFile(new URL('../internal/server/dashboard.html', import.meta.url), 'utf8')
  const script = html.split('<script>')[1].split('</script>')[0]
  const elements = Object.fromEntries(
    ['token', 'status', 'refresh', 'clear-token', 'credentials', 'queues', 'crons', 'jobs']
      .map(id => [id, new Element()])
  )
  const storage = new Map(savedToken ? [['taskd.token', savedToken]] : [])
  const requests = []
  const context = vm.createContext({
    document: {
      getElementById: id => elements[id],
      createElement: () => new Element()
    },
    Node: Element,
    sessionStorage: {
      getItem: key => storage.get(key),
      setItem: (key, value) => storage.set(key, value),
      removeItem: key => storage.delete(key)
    },
    fetch: async (url, options) => {
      requests.push({ url, ...options })
      return fetcher(url, options)
    },
    AbortSignal,
    setInterval: () => 0,
    console
  })
  vm.runInContext(script, context)
  await settle()
  return { elements, storage, requests }
}

function response(payload, status = 200) {
  return { ok: status < 400, status, json: async () => payload }
}

function tableRows(table) {
  return table.children[1].children
}

test('token is restored, sent on GET/POST, saved and cleared', async () => {
  const app = await dashboard(url => response({
    ok: true,
    queues: url === '/api/queues' ? [{ name: 'test', concurrency: 1 }] : undefined
  }), 'old-secret')
  assert.equal(app.elements.token.value, 'old-secret')
  assert.equal(app.requests[0].headers['X-Taskd-Token'], 'old-secret')
  app.elements.token.value = 'new-secret'
  await app.elements.credentials.fire('submit')
  assert.equal(app.storage.get('taskd.token'), 'new-secret')
  const button = tableRows(app.elements.queues)[0].children[7].children[0]
  await button.fire('click')
  const post = app.requests.find(request => request.method === 'POST')
  assert.equal(post.url, '/api/queues/test/pause')
  assert.equal(post.headers['X-Taskd-Token'], 'new-secret')
  await app.elements['clear-token'].fire('click')
  assert.equal(app.storage.has('taskd.token'), false)
  assert.equal(app.elements.token.value, '')
  assert.equal(app.elements.jobs.children.length, 0)
})

test('HTTP auth and service errors are visible, and failed POST is reported', async () => {
  const denied = await dashboard(() => response({}, 401))
  assert.match(denied.elements.status.textContent, /认证失败.*401/)
  assert.equal(denied.elements.status.dataset.error, 'true')
  const broken = await dashboard(() => response({}, 503))
  assert.match(broken.elements.status.textContent, /HTTP 503/)
  const app = await dashboard((url, options) => options.method === 'POST'
    ? response({}, 500)
    : response({ ok: true, queues: [{ name: 'test' }] }))
  const button = tableRows(app.elements.queues)[0].children[7].children[0]
  await button.fire('click')
  assert.match(app.elements.status.textContent, /HTTP 500/)
  assert.equal(button.disabled, false)
})

test('untrusted queue, cron, job and output fields are rendered only as text', async () => {
  const attack = '<img src=x onerror="globalThis.injected=true">'
  const app = await dashboard(() => response({
    ok: true,
    queues: [{ name: attack, concurrency: 1 }],
    crons: [{ id: attack, name: attack, expr: '* * * * *', handler: attack }],
    jobs: [{ id: attack, handler: attack, status: attack, stdout: attack }]
  }))
  assert.equal(tableRows(app.elements.queues)[0].children[0].textContent, attack)
  assert.equal(tableRows(app.elements.crons)[0].children[1].textContent, attack)
  assert.equal(tableRows(app.elements.jobs)[0].children[3].textContent, attack)
  assert.equal(tableRows(app.elements.jobs)[0].children[6].textContent, attack)
  const button = tableRows(app.elements.queues)[0].children[7].children[0]
  await button.fire('click')
  const post = app.requests.find(request => request.method === 'POST')
  assert.equal(post.url, '/api/queues/' + encodeURIComponent(attack) + '/pause')
})


test('clearing credentials discards an older in-flight refresh', async () => {
  let finish
  const pending = new Promise(resolve => { finish = resolve })
  const app = await dashboard(async () => {
    await pending
    return response({ ok: true, queues: [{ name: 'stale' }] })
  }, 'secret')
  await app.elements['clear-token'].fire('click')
  finish()
  await settle()
  assert.equal(app.elements.queues.children.length, 0)
  assert.match(app.elements.status.textContent, /凭据已清除/)
})
