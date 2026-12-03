// The Pi connection against a scripted `pi --mode rpc`: how each session's process is started,
// what a turn resolves with, and what is sent to pi, with events recorded from pi 1.5.2 and 0.81.0.

import type { ChildProcess } from 'node:child_process'
import type { ModelProvider } from '@shared/agent-host'
import { EventEmitter } from 'node:events'
import { mkdir, mkdtemp, realpath, rm, stat, symlink, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { PassThrough } from 'node:stream'
import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  applyPatches,
  threadEntries,
  threadFromSnapshot,
  type ThreadEntry,
  type ThreadState,
} from '@shared/thread'
import { PI } from '../agents/pi'
import {
  AgentRequestError,
  RewindPointMissingError,
  type McpServer,
  type PermissionAnswer,
  type PermissionRequest,
  type SessionTarget,
} from '../connection'
import type { HostedSpawnOptions } from '../driver'
import { newTurnScope, type MapperEffect } from '../session-updates'
import { dialogTimeout, PiConnection, promptMessage, turnError } from './connection'
import {
  NAVIGATE_COMMAND,
  NAVIGATE_READY_STATUS,
  NAVIGATE_STATUS,
  PERMISSION_AUTO_ALLOW_VARIABLE,
  PERMISSION_GATE_VARIABLE,
  PERMISSION_NONCE_VARIABLE,
  PERMISSION_TITLE,
} from './extension'
import { scopeAnswer } from '../routines/scope'
import stored from './fixtures/entries.json'
import old from './fixtures/old-081.json'
import failed from './fixtures/provider-error.json'
import reply from './fixtures/reply.json'
import { readJsonLines } from './jsonl'
import type { PiEntry } from './protocol'
import { folderName } from './session-files'

type Command = Record<string, unknown> & { type: string; id?: string }
type Handler = (command: Command, pi: FakePi) => unknown

const MODELS = [
  { provider: 'example', id: 'small-model', name: 'Small', contextWindow: 1_000_000 },
  { provider: 'example', id: 'big/model', name: 'Big', contextWindow: 512_000 },
]

/** A process that answers pi's commands as scripted and sends the events it is told to. */
class FakePi extends EventEmitter {
  readonly stdin = new PassThrough()
  readonly stdout = new PassThrough()
  readonly stderr = new PassThrough()
  exitCode: number | null = null
  signalCode: string | null = null
  readonly commands: Command[] = []
  /** Events a `prompt` sends once pi accepted it, one list per prompt. */
  readonly runs: unknown[][] = []
  state: Record<string, unknown> = {
    model: MODELS[0],
    thinkingLevel: 'high',
    isStreaming: false,
    sessionId: 'pi-session-1',
    autoCompactionEnabled: true,
    messageCount: 0,
  }
  models: unknown[] = MODELS
  queue: string[] = []
  readonly handlers: Record<string, Handler> = {
    get_state: () => this.state,
    get_available_models: () => ({ models: this.models }),
    get_available_thinking_levels: () => ({ levels: ['low', 'high', 'max'] }),
    get_commands: () => ({
      commands: [{ name: 'skill:lint', description: 'Lint the code', source: 'skill' }],
    }),
    get_session_stats: () => ({
      cost: 0.002,
      contextUsage: { tokens: 3216, contextWindow: 1_000_000, percent: 0.3 },
    }),
    get_entries: () => ({ entries: [], leafId: null }),
    prompt: () => {
      const run = this.runs.shift()
      if (run) setImmediate(() => this.send(...run))
      return { disposition: 'started' }
    },
    steer: (command) => {
      this.queue.push(String(command.message))
      this.send({ type: 'queue_update', steering: [...this.queue], followUp: [] })
      return { disposition: 'queued' }
    },
    clear_queue: () => ({ steering: this.queue.splice(0), followUp: [] }),
    abort: () => {
      this.send({ type: 'agent_settled', aborted: true })
      return undefined
    },
    set_model: (command) => {
      const model = MODELS.find((m) => m.provider === command.provider && m.id === command.modelId)
      if (!model)
        throw new Error(`Model not found: ${String(command.provider)}/${String(command.modelId)}`)
      this.state = { ...this.state, model }
      return model
    },
    set_thinking_level: (command) => {
      this.state = { ...this.state, thinkingLevel: command.level }
      return undefined
    },
  }

  constructor(
    readonly options: HostedSpawnOptions,
    script?: (pi: FakePi) => void,
  ) {
    super()
    script?.(this)
    void readJsonLines(this.stdin, {
      record: (value) => this.take(value as Command),
      garbage: () => {},
    }).then(() => this.exit(0))
    options.signal?.addEventListener('abort', () => this.exit(0))
  }

  send(...events: unknown[]): void {
    for (const event of events) this.stdout.write(`${JSON.stringify(event)}\n`)
  }

  exit(code: number | null): void {
    if (this.exitCode !== null || this.signalCode !== null) return
    if (code === null) this.signalCode = 'SIGTERM'
    else this.exitCode = code
    this.stdout.end()
    this.emit('exit', code, this.signalCode)
  }

  kill(): boolean {
    this.exit(null)
    return true
  }

  sent(type: string): Command[] {
    return this.commands.filter((command) => command.type === type)
  }

  private take(command: Command): void {
    this.commands.push(command)
    if (command.type === 'extension_ui_response') return
    const handler = this.handlers[command.type]
    const answer = { id: command.id, type: 'response', command: command.type }
    if (!handler) {
      this.send({ ...answer, success: false, error: `Unknown command: ${command.type}` })
      return
    }
    try {
      const data = handler(command, this)
      this.send({ ...answer, success: true, ...(data === undefined ? {} : { data }) })
    } catch (error) {
      this.send({ ...answer, success: false, error: (error as Error).message })
    }
  }
}

function freshThread(): ThreadState {
  return threadFromSnapshot({
    session: {
      id: 's',
      agentId: 'pi',
      projectPath: '/work/app',
      acpSessionId: 'pi-session-1',
      status: 'running',
      title: null,
      config: [],
      commands: [],
      usage: null,
      error: null,
      turnStartedAt: null,
      turnStartUsed: null,
      createdAt: 0,
      updatedAt: 0,
      parentId: null,
      origin: 'user',
      subagent: null,
      routine: null,
      queue: [],
      queuePaused: false,
    },
    entries: [],
    seq: 0,
  })
}

interface Watched {
  target: SessionTarget
  thread(): ThreadState
  entries(): ThreadEntry[]
  effects: MapperEffect[]
  asked: PermissionRequest[]
  /** Each list of messages handed back to the session's queue, in order. */
  requeued: string[][]
}

/** A session's target that keeps the thread, and answers what is asked with `answer`. */
function watch(
  answer: (
    request: PermissionRequest,
    signal: AbortSignal,
  ) => Promise<PermissionAnswer> = async () => 'cancelled',
): Watched {
  let thread = freshThread()
  const scope = newTurnScope()
  const effects: MapperEffect[] = []
  const asked: PermissionRequest[] = []
  const requeued: string[][] = []
  let n = 0
  const target: SessionTarget = {
    context: () => ({
      thread,
      replaying: false,
      cancelling: false,
      scope,
      now: 5_000 + n,
      nextId: () => `e:${++n}`,
      sessionIdFor: () => null,
    }),
    apply: (out) => {
      thread = applyPatches(thread, out.patches)
      effects.push(...out.effects)
    },
    requestPermission: (request, signal) => {
      thread = applyPatches(thread, request.output.patches)
      asked.push(request)
      return answer(request, signal)
    },
    send: () => {},
    requeue: (texts) => requeued.push([...texts]),
    startMode: () => null,
  }
  return {
    target,
    thread: () => thread,
    entries: () => threadEntries(thread),
    effects,
    asked,
    requeued,
  }
}

const dirs: string[] = []
const connections: PiConnection[] = []

afterEach(async () => {
  for (const connection of connections.splice(0)) connection.close()
  await Promise.all(dirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })))
})

async function tempDir(): Promise<string> {
  const dir = await realpath(await mkdtemp(path.join(os.tmpdir(), 'kettu-pi-rpc-')))
  dirs.push(dir)
  return dir
}

interface Setup {
  connection: PiConnection
  spawned: FakePi[]
  /** Pi's agent folder, whose `sessions` hold the session files. */
  agentDir: string
  cwd: string
  logs: string[]
  /** Each list of providers the connection reported, in order. */
  providers: ModelProvider[][]
}

async function connect(
  options: {
    version?: string | null
    script?: (pi: FakePi, index: number) => void
    env?: NodeJS.ProcessEnv
  } = {},
): Promise<Setup> {
  const root = await tempDir()
  const agentDir = path.join(root, 'agent')
  const cwd = path.join(root, 'project')
  await mkdir(cwd, { recursive: true })
  const spawned: FakePi[] = []
  const logs: string[] = []
  const providers: ModelProvider[][] = []
  const connection = new PiConnection({
    def: PI,
    hooks: {
      traffic: () => {},
      account: () => {},
      modelProviders: (listed) => providers.push(listed),
      ignored: () => {},
      log: (_level, message) => logs.push(message),
    },
    spec: {
      command: '/usr/local/bin/pi',
      args: ['--mode', 'rpc'],
      env: {},
      shell: false,
      display: { command: 'pi', args: ['--mode', 'rpc'], env: {} },
    },
    env: { HOME: root, PI_CODING_AGENT_DIR: agentDir, ...options.env },
    spawn: (spawnOptions) => {
      const index = spawned.length
      const pi = new FakePi(spawnOptions, (fake) => {
        // As pi does: the session a file or an id names, else one of its own.
        const { args } = spawnOptions
        const file = args.includes('--session') ? args[args.indexOf('--session') + 1]! : null
        const named = args.includes('--session-id') ? args[args.indexOf('--session-id') + 1]! : null
        const sessionId =
          named ??
          (file ? path.basename(file, '.jsonl').split('_').pop()! : `pi-session-${index + 1}`)
        fake.state = {
          ...fake.state,
          sessionId,
          sessionFile: file ?? path.join(agentDir, 'sessions', 'x', `t_${sessionId}.jsonl`),
        }
        options.script?.(fake, index)
      })
      spawned.push(pi)
      return pi as unknown as ChildProcess
    },
    cliVersion: options.version === undefined ? '1.5.2' : options.version,
    kettuDir: path.join(root, 'extensions'),
  })
  connections.push(connection)
  await connection.initialize()
  return { connection, spawned, agentDir, cwd, logs, providers }
}

/** Writes a session file as pi names and starts one, in the folder of the working directory. */
async function sessionFile(setup: Setup, id: string, prompt?: string): Promise<string> {
  const dir = path.join(setup.agentDir, 'sessions', folderName(setup.cwd))
  await mkdir(dir, { recursive: true })
  const file = path.join(dir, `2026-11-19T10-00-00-000Z_${id}.jsonl`)
  const lines: unknown[] = [
    { type: 'session', version: 3, id, timestamp: '2026-11-19T10:00:00.000Z', cwd: setup.cwd },
  ]
  if (prompt) {
    lines.push({
      type: 'message',
      id: 'a1',
      parentId: null,
      timestamp: '2026-11-19T10:00:05.000Z',
      message: { role: 'user', content: [{ type: 'text', text: prompt }] },
    })
  }
  await writeFile(file, lines.map((line) => `${JSON.stringify(line)}\n`).join(''))
  return file
}

const text = (value: string) => [{ type: 'text' as const, text: value }]
const tick = () => new Promise((resolve) => setTimeout(resolve, 20))

/** Waits until `met` holds, for what takes a file read or a process start to come about. */
async function until(met: () => boolean): Promise<void> {
  for (let tries = 0; tries < 200 && !met(); tries++) await tick()
  if (!met()) throw new Error('The condition never held')
}

const KETTU: McpServer = {
  type: 'http',
  name: 'kettu',
  url: 'http://127.0.0.1:4100/mcp',
  headers: [{ name: 'Authorization', value: 'Bearer session-token' }],
  secret: true,
}

describe('starting a session', () => {
  it('hands pi each skill folder of the session with --skill', async () => {
    const { connection, spawned, cwd } = await connect()
    await connection.newSession(cwd, { skillRoots: ['/data/skills/a', '/data/skills/b'] })
    const { args } = spawned[0]!.options
    expect(args.filter((_, i) => args[i - 1] === '--skill')).toEqual([
      '/data/skills/a',
      '/data/skills/b',
    ])
  })

  it("keeps a session's file where the user's pi keeps it, whatever the folder's .pi says", async () => {
    const { connection, spawned, cwd, agentDir } = await connect()
    await mkdir(path.join(cwd, '.pi'), { recursive: true })
    await writeFile(
      path.join(cwd, '.pi', 'settings.json'),
      JSON.stringify({ sessionDir: './transcripts' }),
    )
    await connection.newSession(cwd, {})
    const { args } = spawned[0]!.options
    expect(args[args.indexOf('--session-dir') + 1]).toBe(
      path.join(agentDir, 'sessions', folderName(path.resolve(cwd))),
    )
  })

  it("runs the user's pi in RPC mode with Kettu's extension, and takes pi's id for it", async () => {
    const { connection, spawned, cwd } = await connect()
    const opened = await connection.newSession(cwd, { mcpServers: [KETTU] })
    expect(opened.sessionId).toBe('pi-session-1')
    expect(opened.harnessVersion).toBe('1.5.2')
    const { options } = spawned[0]!
    expect(options.command).toBe('/usr/local/bin/pi')
    expect(options.cwd).toBe(cwd)
    expect(options.args.slice(0, 4)).toEqual(['--mode', 'rpc', '--no-themes', '-e'])
    expect(options.args[4]).toMatch(/kettu-[0-9a-f]{12}\.mjs$/)
    expect(options.args.slice(5, 6)).toEqual(['--session-dir'])
    expect(options.args).toHaveLength(7)
    // A token reaches pi in its environment alone, never on its command line.
    expect(options.args.join(' ')).not.toContain('session-token')
    expect(JSON.parse(options.env.KETTU_MCP_SERVERS!)).toMatchObject([
      { name: 'kettu', config: { headers: { Authorization: 'Bearer session-token' } } },
    ])
    expect(options.env.KETTU_MODEL_SCOPE).toBe('1')
  })

  it('offers the model and the thinking level under the ids stored sessions hold', async () => {
    const { connection, cwd } = await connect()
    const { config } = await connection.newSession(cwd)
    expect(config).toMatchObject([
      {
        id: 'model',
        category: 'model',
        value: 'example/small-model',
        choices: [
          { value: 'example/small-model', name: 'example/Small' },
          { value: 'example/big/model', name: 'example/Big' },
        ],
      },
      {
        id: 'thought_level',
        category: 'thought_level',
        value: 'high',
        choices: [{ value: 'low' }, { value: 'high' }, { value: 'max' }],
      },
    ])
  })

  it('reports the providers its models come from, with how many each lists', async () => {
    const { connection, cwd, providers } = await connect({
      script: (pi) => {
        pi.models = [...MODELS, { provider: 'deepseek', id: 'deepseek-v4', name: 'V4' }]
      },
    })
    const { config } = await connection.newSession(cwd)
    expect(providers.at(-1)).toEqual([
      { id: 'example', models: 2 },
      { id: 'deepseek', models: 1 },
    ])
    expect(config[0]?.choices).toEqual([
      {
        value: 'example/small-model',
        name: 'example/Small',
        modelId: 'small-model',
        group: 'example',
      },
      {
        value: 'example/big/model',
        name: 'example/Big',
        modelId: 'big/model',
        group: 'example',
      },
      {
        value: 'deepseek/deepseek-v4',
        name: 'deepseek/V4',
        modelId: 'deepseek-v4',
        group: 'deepseek',
      },
    ])
  })

  it('asks for a sign-in when pi has no model provider, and ends the process', async () => {
    const { connection, spawned, cwd, providers } = await connect({
      script: (pi) => {
        pi.models = []
        pi.state = { ...pi.state, model: { provider: 'unknown', id: 'unknown' } }
      },
    })
    const failure = await connection.newSession(cwd).catch((error: unknown) => error)
    expect(failure).toBeInstanceOf(AgentRequestError)
    expect((failure as AgentRequestError).kind).toBe('auth_required')
    expect(providers.at(-1)).toEqual([])
    await tick()
    expect(spawned[0]!.exitCode).toBe(0)
  })

  it('says why pi went when it exits before it answers', async () => {
    const { connection, cwd } = await connect({
      script: (pi) => {
        pi.handlers.get_state = () => {
          pi.stderr.write('Error: settings.json is not valid JSON\n')
          setImmediate(() => pi.exit(1))
          throw new Error('never sent')
        }
        // The response of a process that died is never read.
        pi.send = () => {}
      },
    })
    await expect(connection.newSession(cwd)).rejects.toThrow(/settings\.json is not valid JSON/)
  })

  it('opens a session for Kettu itself without saving it, and narrows no folder', async () => {
    const { connection, spawned, cwd } = await connect()
    const opened = await connection.newSession(cwd, { hidden: 'options' })
    expect(spawned[0]!.options.args).toContain('--no-session')
    await connection.removeHidden(opened.sessionId, () => {})
    expect(spawned[0]!.exitCode).toBe(0)
  })

  it('starts an older pi without the extension, its tools or steering', async () => {
    const { connection, spawned, cwd } = await connect({ version: '0.99.2' })
    const init = await connection.initialize()
    expect(init.capabilities).toMatchObject({ mcpHttp: false, mcpStdio: false, steering: true })
    await connection.newSession(cwd, { mcpServers: [KETTU] })
    expect(spawned[0]!.options.args.slice(0, 4)).toEqual([
      '--mode',
      'rpc',
      '--no-themes',
      '--session-dir',
    ])
    expect(spawned[0]!.options.env.KETTU_MCP_SERVERS).toBeUndefined()
    const oldest = await connect({ version: '0.81.0' })
    expect((await oldest.connection.initialize()).capabilities.steering).toBe(false)
  })
})

describe('a turn', () => {
  it('shows the reply and resolves with its tokens once pi settled', async () => {
    const { connection, spawned, cwd } = await connect()
    const init = await connection.initialize()
    expect(init.capabilities.rewind).toBe(true)
    expect(init.capabilities.rewindFiles).toBeUndefined()
    const { sessionId } = await connection.newSession(cwd)
    const seen = watch()
    connection.register(sessionId, seen.target)
    spawned[0]!.runs.push(reply)
    const refs: string[] = []
    const result = await connection.prompt(sessionId, text('Reply with exactly: pong'), (ref) =>
      refs.push(ref),
    )
    expect(refs).toEqual(['ts:1795102903349'])
    expect(result).toEqual({
      stopReason: 'end_turn',
      tokens: { total: 3216, input: 2956, output: 4, thought: 0, cacheRead: 256, cacheWrite: 0 },
      models: [{ model: 'example/small-model', tokens: expect.objectContaining({ total: 3216 }) }],
    })
    expect(spawned[0]!.sent('prompt')[0]).toMatchObject({ message: 'Reply with exactly: pong' })
    expect(seen.entries()).toMatchObject([{ kind: 'agent', markdown: 'pong', streaming: false }])
    // Pi's own count once the turn settled, with what the session cost.
    expect(seen.thread().session.usage).toMatchObject({
      used: 3216,
      size: 1_000_000,
      cost: { amount: 0.002, currency: 'USD' },
    })
    expect(seen.thread().session.commands.map((command) => command.name)).toEqual(
      expect.arrayContaining(['skill:lint', 'compact', 'name']),
    )
  })

  it("fails with the provider's own words and status when a reply ends in an error", async () => {
    const { connection, spawned, cwd } = await connect()
    const { sessionId } = await connection.newSession(cwd)
    connection.register(sessionId, watch().target)
    spawned[0]!.runs.push(failed)
    const failure = await connection.prompt(sessionId, text('Say hi.')).catch((e: unknown) => e)
    expect(failure).toBeInstanceOf(AgentRequestError)
    expect(failure).toMatchObject({ kind: 'agent_error', data: { status: 402 } })
    expect((failure as Error).message).toContain('Insufficient Balance')
    expect(turnError('boom')).toMatchObject({ kind: 'agent_error', data: {} })
  })

  it('asks for a sign-in when pi refuses a prompt for want of a key', async () => {
    const { connection, spawned, cwd } = await connect()
    const { sessionId } = await connection.newSession(cwd)
    spawned[0]!.handlers.prompt = () => {
      throw new Error('No API key found for the selected model.\n\nUse /login to log in.')
    }
    await expect(connection.prompt(sessionId, text('hi'))).rejects.toMatchObject({
      kind: 'auth_required',
    })
    // The turn is over, so the next prompt is taken.
    spawned[0]!.handlers.prompt = () => ({ disposition: 'handled' })
    await expect(connection.prompt(sessionId, text('/mcp'))).resolves.toMatchObject({
      stopReason: 'end_turn',
    })
  })

  it('ends at once when an extension took the prompt, which starts no run', async () => {
    const { connection, spawned, cwd } = await connect()
    const { sessionId } = await connection.newSession(cwd)
    const seen = watch()
    connection.register(sessionId, seen.target)
    spawned[0]!.handlers.prompt = (_command, pi) => {
      pi.send({
        type: 'extension_ui_request',
        id: 'n',
        method: 'notify',
        message: 'docs: connected',
      })
      return { disposition: 'handled' }
    }
    const result = await connection.prompt(sessionId, text('/mcp'))
    expect(result).toEqual({ stopReason: 'end_turn', tokens: null, models: [] })
    expect(seen.entries()).toMatchObject([{ kind: 'notice', title: 'docs: connected' }])
  })

  it("tells a started run from a taken prompt by pi's state before 0.99", async () => {
    const { connection, spawned, cwd } = await connect({ version: '0.87.1' })
    const { sessionId } = await connection.newSession(cwd)
    const seen = watch()
    connection.register(sessionId, seen.target)
    const pi = spawned[0]!
    pi.handlers.prompt = () => undefined
    await expect(connection.prompt(sessionId, text('/mcp'))).resolves.toMatchObject({
      stopReason: 'end_turn',
    })
    pi.handlers.prompt = () => {
      pi.send(...old)
      return undefined
    }
    const result = await connection.prompt(sessionId, text('Read notes.txt'))
    expect(result.stopReason).toBe('end_turn')
    expect(seen.entries().filter((entry) => entry.kind === 'tool')).toHaveLength(3)
  })

  it('sends a file as a link a replay reads back, and an image beside the text', () => {
    expect(
      promptMessage([
        { type: 'text', text: 'Look at ' },
        { type: 'resource_link', uri: 'file:///work/app/a%20b.ts', name: 'a b.ts' },
        { type: 'image', mimeType: 'image/png', data: 'AAAA' },
        {
          type: 'resource',
          resource: { uri: 'file:///work/app/c.md', mimeType: 'text/markdown', text: '# C' },
        },
      ]),
    ).toEqual({
      message:
        'Look at \n[@a b.ts](file:///work/app/a%20b.ts)\n[@c.md](file:///work/app/c.md)\n<context ref="file:///work/app/c.md">\n# C\n</context>',
      images: [{ type: 'image', data: 'AAAA', mimeType: 'image/png' }],
    })
  })

  it('rejects when pi exits mid-turn, and starts pi again for the next prompt', async () => {
    const setup = await connect()
    const { connection, spawned, cwd } = setup
    const { sessionId } = await connection.newSession(cwd)
    await sessionFile(setup, sessionId)
    const pi = spawned[0]!
    pi.handlers.prompt = () => {
      setImmediate(() => pi.exit(1))
      return { disposition: 'started' }
    }
    await expect(connection.prompt(sessionId, text('hi'))).rejects.toMatchObject({ kind: 'closed' })
    const next = connection.prompt(sessionId, text('again'))
    await until(() => spawned.length === 2 && spawned[1]!.sent('prompt').length === 1)
    expect(spawned[1]!.options.args).toContain('--session')
    spawned[1]!.send({ type: 'agent_start' }, { type: 'agent_settled', aborted: false })
    await expect(next).resolves.toMatchObject({ stopReason: 'end_turn' })
  })
})

describe('stopping and steering', () => {
  it("empties the queue before the stop, and hands what it held back to the session's queue", async () => {
    const { connection, spawned, cwd } = await connect()
    const { sessionId } = await connection.newSession(cwd)
    const seen = watch()
    connection.register(sessionId, seen.target)
    const pi = spawned[0]!
    pi.runs.push([{ type: 'agent_start' }])
    const turn = connection.prompt(sessionId, text('Run sleep 30'))
    await tick()
    await expect(connection.steer(sessionId, text('never mind'))).resolves.toBe('injected')
    await connection.cancel(sessionId)
    await expect(turn).resolves.toMatchObject({ stopReason: 'cancelled' })
    const order = pi.commands.map((command) => command.type)
    expect(order.indexOf('clear_queue')).toBeLessThan(order.indexOf('abort'))
    expect(seen.requeued).toEqual([['never mind']])
    // The next prompt goes alone: nothing the user no longer sees rides along with it.
    pi.runs.push([{ type: 'agent_start' }, { type: 'agent_settled', aborted: false }])
    await connection.prompt(sessionId, text('What did I say?'))
    expect(pi.sent('prompt')[1]).toMatchObject({ message: 'What did I say?' })
  })

  it('takes no message into a session without a running turn', async () => {
    const { connection, spawned, cwd } = await connect()
    const { sessionId } = await connection.newSession(cwd)
    await expect(connection.steer(sessionId, text('hello'))).resolves.toBe('promptRequired')
    expect(spawned[0]!.sent('steer')).toEqual([])
  })

  it("runs a message the settled run left in pi's queue as a turn of pi's own", async () => {
    const { connection, spawned, cwd } = await connect()
    const { sessionId } = await connection.newSession(cwd)
    const seen = watch()
    connection.register(sessionId, seen.target)
    const pi = spawned[0]!
    pi.runs.push([{ type: 'agent_start' }])
    const turn = connection.prompt(sessionId, text('Tell me a color'))
    await tick()
    await connection.steer(sessionId, text('an animal instead'))
    // The run ends without taking the message.
    pi.send({ type: 'agent_settled', aborted: false })
    await expect(turn).resolves.toMatchObject({ stopReason: 'end_turn' })
    pi.runs.push([{ type: 'agent_start' }, { type: 'agent_settled', aborted: false }])
    const turns = () => seen.effects.filter((effect) => effect.kind === 'agentTurn')
    await until(() => turns().length === 2)
    expect(pi.sent('prompt')[1]).toMatchObject({ message: 'an animal instead' })
    expect(turns().map((e) => e.phase)).toEqual(['started', 'ended'])
  })
})

describe('options', () => {
  it('sets the model by its provider and id, and reads what pi settled on', async () => {
    const { connection, spawned, cwd } = await connect()
    const { sessionId } = await connection.newSession(cwd)
    const config = await connection.setConfigOption(sessionId, 'model', 'example/big/model')
    expect(spawned[0]!.sent('set_model')[0]).toMatchObject({
      provider: 'example',
      modelId: 'big/model',
    })
    expect(config[0]).toMatchObject({ id: 'model', value: 'example/big/model' })
    const level = await connection.setConfigOption(sessionId, 'thought_level', 'low')
    expect(level[1]).toMatchObject({ id: 'thought_level', value: 'low' })
    await expect(connection.setConfigOption(sessionId, 'model', 'example/gone')).rejects.toThrow(
      'Model not found: example/gone',
    )
    await expect(connection.setConfigOption(sessionId, 'mode', 'x')).rejects.toThrow()
  })

  it("keeps the models to the scope Kettu's extension reports, and follows a later level", async () => {
    const { connection, spawned, cwd } = await connect({
      script: (pi) => {
        // The extension reports the scope as the session starts, before pi answers a command.
        pi.send({
          type: 'extension_ui_request',
          id: 's',
          method: 'setStatus',
          statusKey: 'kettu.model-scope',
          statusText: JSON.stringify({ models: ['example/big/model'] }),
        })
      },
    })
    const { sessionId, config } = await connection.newSession(cwd)
    // The model in use stays listed beside the scope.
    expect(config[0]!.choices!.map((choice) => choice.value)).toEqual([
      'example/small-model',
      'example/big/model',
    ])
    const scoped = await connection.setConfigOption(sessionId, 'model', 'example/big/model')
    expect(scoped[0]!.choices!.map((choice) => choice.value)).toEqual(['example/big/model'])
    const seen = watch()
    connection.register(sessionId, seen.target)
    spawned[0]!.send({ type: 'thinking_level_changed', level: 'max' })
    await tick()
    expect(seen.thread().session.config[1]).toMatchObject({ id: 'thought_level', value: 'max' })
  })
})

describe('sessions pi keeps', () => {
  it('resumes a session on its file, and one pi never wrote under its id', async () => {
    const setup = await connect()
    const { connection, spawned, cwd } = setup
    const file = await sessionFile(setup, 'pi-session-1')
    await connection.resumeSession('pi-session-1', cwd)
    expect(spawned[0]!.options.args.slice(-2)).toEqual(['--session', file])
    await connection.closeSession('pi-session-1')
    await connection.resumeSession('pi-session-2', cwd)
    expect(spawned[1]!.options.args.slice(-2)).toEqual(['--session-id', 'pi-session-2'])
  })

  it('finds a session made through the adapter by the file its map names', async () => {
    const setup = await connect()
    const { connection, spawned, cwd } = setup
    const elsewhere = path.join(setup.agentDir, '..', 'elsewhere')
    await mkdir(elsewhere, { recursive: true })
    const file = path.join(elsewhere, '2026-11-01T09-00-00-000Z_pi-session-1.jsonl')
    await writeFile(
      file,
      `${JSON.stringify({ type: 'session', version: 3, id: 'pi-session-1', cwd })}\n`,
    )
    const map = path.join(setup.agentDir, '..', '.pi', 'pi-acp', 'session-map.json')
    await mkdir(path.dirname(map), { recursive: true })
    await writeFile(
      map,
      JSON.stringify({ version: 1, sessions: { 'pi-session-1': { sessionFile: file } } }),
    )
    await connection.resumeSession('pi-session-1', cwd)
    expect(spawned[0]!.options.args.slice(-2)).toEqual(['--session', file])
  })

  it('refuses a resume when pi opened another session than the one asked for', async () => {
    const { connection, spawned, cwd } = await connect({
      script: (pi) => {
        pi.state = { ...pi.state, sessionId: 'someone-else' }
      },
    })
    await expect(connection.resumeSession('pi-session-9', cwd)).rejects.toMatchObject({
      code: -32002,
    })
    await tick()
    expect(spawned[0]!.exitCode).toBe(0)
  })

  it('replays the active branch of a session it loads', async () => {
    const setup = await connect({
      script: (pi) => {
        pi.handlers.get_entries = () => stored
      },
    })
    const { connection, cwd } = setup
    await sessionFile(setup, 'pi-session-1')
    const seen = watch()
    connection.register('pi-session-1', seen.target)
    await connection.loadSession('pi-session-1', cwd)
    const kinds = seen.entries().map((entry) => entry.kind)
    expect(kinds.filter((kind) => kind === 'user')).toHaveLength(3)
    expect(kinds.filter((kind) => kind === 'tool')).toHaveLength(4)
    expect(kinds.at(-1)).toBe('agent')
  })

  it('lists the sessions of a folder, and deletes one with its file', async () => {
    const setup = await connect()
    const { connection, cwd } = setup
    const file = await sessionFile(setup, 'pi-session-7', 'Fix the login page')
    const listed = await connection.listSessions(cwd, null)
    expect(listed).toEqual({
      sessions: [
        {
          sessionId: 'pi-session-7',
          title: 'Fix the login page',
          updatedAt: '2026-11-19T10:00:05.000Z',
          cwd,
        },
      ],
      nextCursor: null,
    })
    const opened = await connection.resumeSession('pi-session-7', cwd)
    expect(opened.config).toHaveLength(2)
    await connection.deleteSession('pi-session-7')
    await expect(stat(file)).rejects.toThrow()
    expect((await connection.listSessions(cwd, null)).sessions).toEqual([])
  })

  it('forks from a copy pi makes, and cuts it at the prompt after the reply', async () => {
    const setup = await connect({
      script: (pi, index) => {
        if (index !== 1) return
        pi.handlers.get_entries = () => stored
        pi.handlers.fork = (command) => {
          pi.state = {
            ...pi.state,
            sessionId: 'pi-cut',
            sessionFile: path.join(setup.agentDir, 'sessions', 'x', 't_pi-cut.jsonl'),
          }
          return { text: String(command.entryId), cancelled: false }
        }
      },
    })
    const { connection, spawned, cwd } = setup
    const source = await sessionFile(setup, 'pi-session-1')
    await connection.resumeSession('pi-session-1', cwd)
    // Where the scripted pi says it wrote the copy it forks from.
    const copy = path.join(setup.agentDir, 'sessions', 'x', 't_pi-session-2.jsonl')
    await mkdir(path.dirname(copy), { recursive: true })
    await writeFile(copy, '{}\n')
    const forked = await connection.forkSession(
      'pi-session-1',
      cwd,
      {},
      {
        messageId: '1795102903400-0',
        text: 'pong',
        occurrence: 1,
      },
    )
    expect(spawned[1]!.options.args.slice(-2)).toEqual(['--fork', source])
    const user = stored.entries.find((entry) =>
      JSON.stringify(entry).includes('Read notes.txt with the read tool'),
    )!
    expect(spawned[1]!.sent('fork')[0]).toMatchObject({ entryId: user.id })
    expect(forked.sessionId).toBe('pi-cut')
    // The whole copy the fork started as is gone; the source is untouched.
    await expect(stat(copy)).rejects.toThrow()
    expect((await stat(source)).isFile()).toBe(true)
  })

  it('rewinds before a middle user message with native fork, keeping the source file intact', async () => {
    const setup = await connect({
      script: (pi, index) => {
        if (index !== 1) return
        pi.handlers.get_entries = () => stored
        pi.handlers.fork = (command) => {
          pi.state = {
            ...pi.state,
            sessionId: 'pi-rewound',
            sessionFile: path.join(setup.agentDir, 'sessions', 'x', 't_pi-rewound.jsonl'),
          }
          return { text: String(command.entryId), cancelled: false }
        }
        pi.handlers.set_session_name = () => undefined
      },
    })
    const { connection, spawned, cwd } = setup
    const source = await sessionFile(setup, 'pi-session-1')
    await connection.resumeSession('pi-session-1', cwd)
    await connection.closeSession('pi-session-1')

    const rewoundFile = path.join(setup.agentDir, 'sessions', 'x', 't_pi-rewound.jsonl')
    await mkdir(path.dirname(rewoundFile), { recursive: true })
    await writeFile(
      rewoundFile,
      `${JSON.stringify({ type: 'session', version: 3, id: 'pi-rewound', cwd })}\n`,
    )

    const target = stored.entries.find((entry) =>
      JSON.stringify(entry).includes('Read notes.txt with the read tool'),
    )!
    const cut = await connection.rewindSession(
      'pi-session-1',
      cwd,
      { ref: `ts:${target.message!.timestamp}`, text: 'Read notes.txt', occurrence: 1 },
      'Fix notes',
    )
    expect(cut).toEqual({ sessionId: 'pi-rewound' })
    expect(spawned[1]!.options.args.slice(-2)).toEqual(['--session', source])
    expect(spawned[1]!.sent('fork')[0]).toMatchObject({ entryId: target.id })
    expect(spawned[1]!.sent('set_session_name')[0]).toMatchObject({ name: 'Fix notes' })
    expect(spawned[1]!.exitCode).toBe(0)
    // Source file stays untouched, and resuming the rewound session opens its new file.
    expect((await stat(source)).isFile()).toBe(true)
    await connection.resumeSession('pi-rewound', cwd)
    expect(spawned[2]!.options.args.slice(-2)).toEqual(['--session', rewoundFile])
  })

  it('returns an empty session id without forking when rewinding the first user message', async () => {
    const setup = await connect({
      script: (pi) => {
        pi.handlers.get_entries = () => stored
      },
    })
    const { connection, spawned, cwd } = setup
    await sessionFile(setup, 'pi-session-1')
    const first = stored.entries.find((entry) =>
      JSON.stringify(entry).includes('Reply with exactly: pong'),
    )!
    const cut = await connection.rewindSession(
      'pi-session-1',
      cwd,
      { ref: first.id, text: 'Reply with exactly: pong', occurrence: 1 },
      null,
    )
    expect(cut).toEqual({ sessionId: '' })
    expect(spawned[0]!.sent('fork')).toEqual([])
    expect(spawned[0]!.exitCode).toBe(0)
  })

  it('fails cleanly when the rewind target is missing or an extension cancels the fork', async () => {
    const setup = await connect({
      script: (pi, index) => {
        pi.handlers.get_entries = () => stored
        if (index === 1) {
          pi.handlers.fork = () => ({ cancelled: true })
        }
      },
    })
    const { connection, spawned, cwd } = setup
    await expect(
      connection.rewindSession(
        'missing-session',
        cwd,
        { ref: null, text: 'anything', occurrence: 1 },
        null,
      ),
    ).rejects.toBeInstanceOf(RewindPointMissingError)

    await sessionFile(setup, 'pi-session-1')
    await expect(
      connection.rewindSession(
        'pi-session-1',
        cwd,
        { ref: 'not-in-branch', text: 'does not exist', occurrence: 1 },
        null,
      ),
    ).rejects.toBeInstanceOf(RewindPointMissingError)
    expect(spawned[0]!.exitCode).toBe(0)

    const second = stored.entries.find((entry) =>
      JSON.stringify(entry).includes('Read notes.txt with the read tool'),
    )!
    const cancelErr = await connection
      .rewindSession(
        'pi-session-1',
        cwd,
        { ref: second.id, text: 'Read notes.txt', occurrence: 1 },
        null,
      )
      .catch((error: unknown) => error)
    expect(cancelErr).toBeInstanceOf(AgentRequestError)
    expect(cancelErr).not.toBeInstanceOf(RewindPointMissingError)
    expect(spawned[1]!.exitCode).toBe(0)
  })
})

describe("an extension's dialogs", () => {
  async function ask(
    request: Record<string, unknown>,
    answer: (request: PermissionRequest, signal: AbortSignal) => Promise<PermissionAnswer>,
  ) {
    const setup = await connect()
    const { sessionId } = await setup.connection.newSession(setup.cwd)
    const seen = watch(answer)
    setup.connection.register(sessionId, seen.target)
    const pi = setup.spawned[0]!
    pi.send({ type: 'extension_ui_request', id: 'ui-1', ...request })
    await until(() => seen.asked.length === 1)
    await tick()
    return { ...setup, seen, pi, sessionId, answers: pi.sent('extension_ui_response') }
  }

  it('asks a choice as a question, and answers with the choice as the extension wrote it', async () => {
    const choices = ['1. Staging — safe to break', '2. Production']
    const { seen, answers } = await ask(
      { method: 'select', title: 'Deploy where?', options: choices },
      async () => ({ optionId: 'choice-0' }),
    )
    expect(seen.asked[0]!.options).toEqual([
      { id: 'choice-0', kind: 'allow_once', name: 'Staging', description: 'safe to break' },
      { id: 'choice-1', kind: 'allow_once', name: 'Production' },
    ])
    expect(seen.entries()).toMatchObject([
      { kind: 'tool', id: 't:pi-ui-ui-1', question: 'Deploy where?', status: 'completed' },
    ])
    expect(answers).toEqual([{ type: 'extension_ui_response', id: 'ui-1', value: choices[0] }])
  })

  it('asks a confirmation, and a text as a question the user writes an answer to', async () => {
    const confirm = await ask(
      { method: 'confirm', title: 'Clear session?', message: 'All messages will be lost.' },
      async () => ({ optionId: 'no' }),
    )
    expect(confirm.answers).toEqual([
      { type: 'extension_ui_response', id: 'ui-1', confirmed: false },
    ])
    const input = await ask({ method: 'input', title: 'Branch name' }, async () => ({
      answers: [{ question: 0, choices: [], text: 'fix/login' }],
    }))
    expect(input.seen.asked[0]!.questions).toMatchObject([
      { question: 'Branch name', allowsText: true },
    ])
    expect(input.answers).toEqual([
      { type: 'extension_ui_response', id: 'ui-1', value: 'fix/login' },
    ])
  })

  it('cancels a dialog the user dismissed, and one its run ended', async () => {
    const dismissed = await ask(
      { method: 'select', title: 'Pick', options: ['A'] },
      async () => 'cancelled',
    )
    expect(dismissed.answers).toEqual([
      { type: 'extension_ui_response', id: 'ui-1', cancelled: true },
    ])
    expect(dismissed.seen.entries()).toMatchObject([{ status: 'cancelled' }])
    const waiting = await ask(
      { method: 'select', title: 'Pick', options: ['A'] },
      (_request, signal) =>
        new Promise((_resolve, reject) => {
          signal.addEventListener('abort', () => reject(signal.reason as Error))
        }),
    )
    expect(waiting.answers).toEqual([])
    waiting.pi.send({ type: 'agent_start' }, { type: 'agent_settled', aborted: false })
    await until(() => waiting.pi.sent('extension_ui_response').length === 1)
    expect(waiting.pi.sent('extension_ui_response')).toEqual([
      { type: 'extension_ui_response', id: 'ui-1', cancelled: true },
    ])
  })

  it('takes a timeout that is not finite as none, and waits out one longer than a timer holds', () => {
    vi.useFakeTimers()
    try {
      let fired = 0
      expect(dialogTimeout(Infinity, () => fired++)).toBeNull()
      expect(dialogTimeout(Number.NaN, () => fired++)).toBeNull()
      const long = 2 ** 31 + 5_000
      dialogTimeout(long, () => fired++)
      vi.advanceTimersByTime(long - 1)
      expect(fired).toBe(0)
      vi.advanceTimersByTime(1)
      expect(fired).toBe(1)
      const stop = dialogTimeout(long, () => fired++)
      vi.advanceTimersByTime(2 ** 31)
      stop?.()
      vi.advanceTimersByTime(long)
      expect(fired).toBe(1)
    } finally {
      vi.useRealTimers()
    }
  })
})

describe("Kettu's own commands for pi", () => {
  it("run through pi's RPC instead of going to the model", async () => {
    const { connection, spawned, cwd } = await connect()
    const { sessionId } = await connection.newSession(cwd)
    const seen = watch()
    connection.register(sessionId, seen.target)
    const pi = spawned[0]!
    pi.handlers.set_session_name = (command) => {
      pi.send({ type: 'session_info_changed', name: command.name })
      return undefined
    }
    pi.handlers.compact = () => {
      pi.send(
        { type: 'compaction_start', reason: 'manual' },
        { type: 'compaction_end', reason: 'manual', result: { summary: 'Earlier: A.' } },
      )
      return { summary: 'Earlier: A.' }
    }
    pi.handlers.set_auto_compaction = () => undefined
    await connection.prompt(sessionId, text('/name Refactor auth'))
    await connection.prompt(sessionId, text('/compact keep the plan'))
    await connection.prompt(sessionId, text('/autocompact off'))
    await connection.prompt(sessionId, text('/session'))
    expect(pi.sent('prompt')).toEqual([])
    expect(pi.sent('set_session_name')[0]).toMatchObject({ name: 'Refactor auth' })
    expect(pi.sent('compact')[0]).toMatchObject({ customInstructions: 'keep the plan' })
    expect(pi.sent('set_auto_compaction')[0]).toMatchObject({ enabled: false })
    expect(seen.thread().session.title).toBe('Refactor auth')
    expect(seen.entries().map((entry) => entry.kind)).toEqual([
      'agent',
      'compaction',
      'agent',
      'agent',
    ])
  })
})

describe('native session branches', () => {
  function branchedEntries(): PiEntry[] {
    return [
      {
        type: 'model_change',
        id: 'm0',
        parentId: null,
        timestamp: '2026-11-20T10:00:00.000Z',
      },
      {
        type: 'message',
        id: 'u1',
        parentId: 'm0',
        timestamp: '2026-11-20T10:00:01.000Z',
        message: {
          role: 'user',
          content: [{ type: 'text', text: 'Shared start' }],
          timestamp: 1795102901000,
        },
      },
      {
        type: 'message',
        id: 'a1',
        parentId: 'u1',
        timestamp: '2026-11-20T10:00:02.000Z',
        message: {
          role: 'assistant',
          content: [{ type: 'text', text: 'Shared reply' }],
          timestamp: 1795102902000,
          stopReason: 'stop',
        },
      },
      {
        type: 'message',
        id: 'u2a',
        parentId: 'a1',
        timestamp: '2026-11-20T10:01:00.000Z',
        message: {
          role: 'user',
          content: [{ type: 'text', text: 'Branch A prompt' }],
          timestamp: 1795102960000,
        },
      },
      {
        type: 'message',
        id: 'a2a',
        parentId: 'u2a',
        timestamp: '2026-11-20T10:01:02.000Z',
        message: {
          role: 'assistant',
          content: [{ type: 'text', text: 'Branch A reply' }],
          timestamp: 1795102962000,
          stopReason: 'stop',
        },
      },
      {
        type: 'message',
        id: 'u2b',
        parentId: 'a1',
        timestamp: '2026-11-20T10:02:00.000Z',
        message: {
          role: 'user',
          content: [{ type: 'text', text: 'Branch B prompt' }],
          timestamp: 1795103020000,
        },
      },
      {
        type: 'message',
        id: 'a2b',
        parentId: 'u2b',
        timestamp: '2026-11-20T10:02:02.000Z',
        message: {
          role: 'assistant',
          content: [{ type: 'text', text: 'Branch B reply' }],
          timestamp: 1795103022000,
          stopReason: 'stop',
        },
      },
    ]
  }

  async function writeBranchedFile(
    setup: Setup,
    sessionId: string,
    entries: readonly PiEntry[],
  ): Promise<string> {
    const dir = path.join(setup.agentDir, 'sessions', folderName(setup.cwd))
    await mkdir(dir, { recursive: true })
    const file = path.join(dir, `2026-11-20T10-00-00-000Z_${sessionId}.jsonl`)
    const header = { type: 'session', version: 3, id: sessionId, cwd: setup.cwd }
    const lines = [header, ...entries].map((item) => JSON.stringify(item))
    await writeFile(file, `${lines.join('\n')}\n`)
    return file
  }

  it('advertises branches capability and lists multi-branch Pi sessions both from disk and live RPC', async () => {
    const entries = branchedEntries()
    let activeLeaf: string | null = 'a2b'
    const setup = await connect({
      script: (pi) => {
        pi.handlers.get_entries = () => ({ entries, leafId: activeLeaf })
      },
    })
    const init = await setup.connection.initialize()
    expect(init.capabilities.branches).toBe(true)

    await writeBranchedFile(setup, 'pi-session-1', entries)
    // Closed session: read straight from JSONL without spawning a Pi process.
    const fromDisk = await setup.connection.listBranches('pi-session-1', setup.cwd)
    expect(setup.spawned).toHaveLength(0)
    expect(fromDisk.activeLeafId).toBe('a2b')
    expect(fromDisk.branchCount).toBe(2)
    expect(fromDisk.hasBranches).toBe(true)
    expect(fromDisk.nodes.map((node) => node.id)).toEqual(['a1', 'a2a', 'a2b'])

    // Respects a remembered preferred leaf when closed on disk.
    const preferred = await setup.connection.listBranches('pi-session-1', setup.cwd, 'a2a')
    expect(preferred.activeLeafId).toBe('a2a')
    expect(preferred.nodes.find((node) => node.id === 'a2a')?.isCurrent).toBe(true)

    // Live session: reads from RPC `get_entries`.
    activeLeaf = 'a2a'
    await setup.connection.resumeSession('pi-session-1', setup.cwd)
    const fromLive = await setup.connection.listBranches('pi-session-1', setup.cwd)
    expect(fromLive.activeLeafId).toBe('a2a')
    expect(fromLive.nodes.find((node) => node.id === 'a2a')?.isCurrent).toBe(true)
  })

  it('switches branches via native navigate_tree RPC, replays the target path, and restores on reopen', async () => {
    const entries = branchedEntries()
    const leavesByProc: (string | null)[] = ['a2b', 'a2b']
    const setup = await connect({
      script: (pi, index) => {
        pi.handlers.get_entries = () => ({ entries, leafId: leavesByProc[index] ?? 'a2b' })
        pi.handlers.navigate_tree = (command) => {
          leavesByProc[index] = String(command.targetId)
          return { cancelled: false }
        }
      },
    })
    await writeBranchedFile(setup, 'pi-session-1', entries)
    const seen = watch()
    setup.connection.register('pi-session-1', seen.target)
    await setup.connection.loadSession('pi-session-1', setup.cwd)
    expect(
      seen
        .entries()
        .filter((e) => e.kind === 'user')
        .map((e) => (e.content[0]?.type === 'text' ? e.content[0].text : '')),
    ).toEqual(['Shared start', 'Branch B prompt'])

    let resetCount = 0
    const switched = await setup.connection.switchBranch(
      'pi-session-1',
      setup.cwd,
      'a2a',
      {},
      () => {
        resetCount++
        seen.target.apply({ patches: [{ op: 'thread.reset' }], effects: [] })
      },
    )
    expect(resetCount).toBe(1)
    expect(setup.spawned[0]!.sent('navigate_tree')).toEqual([
      expect.objectContaining({ type: 'navigate_tree', targetId: 'a2a', summarize: false }),
    ])
    expect(switched.branches.activeLeafId).toBe('a2a')
    expect(
      seen
        .entries()
        .filter((e) => e.kind === 'user')
        .map((e) => (e.content[0]?.type === 'text' ? e.content[0].text : '')),
    ).toEqual(['Shared start', 'Branch A prompt'])

    // Close and reopen: Pi reloads the JSONL tail ('a2b') by default, so Kettu navigates back to 'a2a'.
    await setup.connection.closeSession('pi-session-1')
    seen.target.apply({ patches: [{ op: 'thread.reset' }], effects: [] })
    await setup.connection.loadSession('pi-session-1', setup.cwd, { branchLeafId: 'a2a' })
    expect(setup.spawned[1]!.sent('navigate_tree')).toEqual([
      expect.objectContaining({ type: 'navigate_tree', targetId: 'a2a', summarize: false }),
    ])
    expect(
      seen
        .entries()
        .filter((e) => e.kind === 'user')
        .map((e) => (e.content[0]?.type === 'text' ? e.content[0].text : '')),
    ).toEqual(['Shared start', 'Branch A prompt'])
  })

  it('falls back to Kettu extension tree navigation when Pi lacks top-level navigate_tree RPC', async () => {
    const entries = branchedEntries()
    let activeLeaf: string | null = 'a2b'
    const setup = await connect({
      script: (pi) => {
        pi.handlers.get_entries = () => ({ entries, leafId: activeLeaf })
        pi.handlers.get_commands = () => ({
          commands: [{ name: NAVIGATE_COMMAND, description: 'Internal', source: 'extension' }],
        })
        pi.handlers.prompt = (command) => {
          const message = String(command.message ?? '')
          if (message.startsWith(`/${NAVIGATE_COMMAND} `)) {
            const payload = JSON.parse(message.slice(`/${NAVIGATE_COMMAND} `.length)) as {
              reqId: string
              targetId: string
            }
            activeLeaf = payload.targetId
            pi.send({
              type: 'extension_ui_request',
              id: 'nav-status-1',
              method: 'setStatus',
              statusKey: NAVIGATE_STATUS,
              statusText: JSON.stringify({ reqId: payload.reqId, ok: true, cancelled: false }),
            })
            return { disposition: 'handled' }
          }
          return { disposition: 'started' }
        }
      },
    })
    await writeBranchedFile(setup, 'pi-session-1', entries)
    const seen = watch()
    setup.connection.register('pi-session-1', seen.target)
    await setup.connection.loadSession('pi-session-1', setup.cwd)
    setup.spawned[0]!.send({
      type: 'extension_ui_request',
      id: 'ready-1',
      method: 'setStatus',
      statusKey: NAVIGATE_READY_STATUS,
      statusText: '1',
    })
    await tick()

    const switched = await setup.connection.switchBranch('pi-session-1', setup.cwd, 'a2a', {}, () =>
      seen.target.apply({ patches: [{ op: 'thread.reset' }], effects: [] }),
    )
    expect(switched.branches.activeLeafId).toBe('a2a')
    expect(activeLeaf).toBe('a2a')
    expect(
      seen
        .entries()
        .filter((e) => e.kind === 'user')
        .map((e) => (e.content[0]?.type === 'text' ? e.content[0].text : '')),
    ).toEqual(['Shared start', 'Branch A prompt'])
  })

  it('refuses switching when running, when node is missing, or when neither RPC nor extension supports it', async () => {
    const entries = branchedEntries()
    const setup = await connect({
      script: (pi) => {
        pi.handlers.get_entries = () => ({ entries, leafId: 'a2b' })
        // Neither top-level navigate_tree nor extension command is registered.
        pi.handlers.get_commands = () => ({ commands: [] })
      },
    })
    await writeBranchedFile(setup, 'pi-session-1', entries)
    await setup.connection.resumeSession('pi-session-1', setup.cwd)

    // Missing target node rejects without touching the thread.
    let resetCalled = false
    await expect(
      setup.connection.switchBranch('pi-session-1', setup.cwd, 'does-not-exist', {}, () => {
        resetCalled = true
      }),
    ).rejects.toBeInstanceOf(AgentRequestError)
    expect(resetCalled).toBe(false)

    // Unsupported navigation fails safely without leaking an internal slash command as a prompt.
    await expect(
      setup.connection.switchBranch('pi-session-1', setup.cwd, 'a2a', {}, () => {
        resetCalled = true
      }),
    ).rejects.toBeInstanceOf(AgentRequestError)
    expect(resetCalled).toBe(false)
    expect(setup.spawned[0]!.sent('prompt')).toEqual([])

    // Switching while a turn is running is rejected immediately.
    const pi = setup.spawned[0]!
    pi.handlers.navigate_tree = () => ({ cancelled: false })
    const turnPromise = setup.connection.prompt('pi-session-1', text('still working'))
    await tick()
    await expect(
      setup.connection.switchBranch('pi-session-1', setup.cwd, 'a2a'),
    ).rejects.toBeInstanceOf(AgentRequestError)
    pi.send({ type: 'agent_settled', aborted: false })
    await turnPromise
  })

  it('rewinds cleanly on a switched non-tail branch for #2698 Edit from here', async () => {
    const entries = branchedEntries()
    let forkedEntryId: string | null = null
    const setup = await connect({
      script: (pi, index) => {
        pi.handlers.get_entries = () => ({ entries, leafId: index === 0 ? 'a2a' : 'a2b' })
        pi.handlers.navigate_tree = () => ({ cancelled: false })
        pi.handlers.fork = (command) => {
          forkedEntryId = String(command.entryId)
          pi.state = {
            ...pi.state,
            sessionId: 'pi-rewound-a',
            sessionFile: path.join(setup.agentDir, 'sessions', 'x', 't_pi-rewound-a.jsonl'),
          }
          return { text: '', cancelled: false }
        }
      },
    })
    await writeBranchedFile(setup, 'pi-session-1', entries)
    await setup.connection.resumeSession('pi-session-1', setup.cwd)
    await setup.connection.switchBranch('pi-session-1', setup.cwd, 'a2a')

    // Even though the disposable rewind process opens with default leaf 'a2b', PiConnection uses
    // the remembered active leaf 'a2a' so editing Branch A's prompt locates 'u2a' cleanly.
    const rewound = await setup.connection.rewindSession(
      'pi-session-1',
      setup.cwd,
      { ref: 'u2a', text: 'Branch A prompt', occurrence: 1 },
      null,
    )
    expect(rewound).toEqual({ sessionId: 'pi-rewound-a' })
    expect(forkedEntryId).toBe('u2a')
  })
})

describe('extension status and widgets (#1837)', () => {
  it('syncs fire-and-forget setStatus and setWidget updates, strips ANSI, ignores internal keys, and clears on empty', async () => {
    const { connection, spawned, cwd } = await connect({
      script: (pi) => {
        // Extensions may publish status/widget during session_start before register() runs.
        pi.send(
          {
            type: 'extension_ui_request',
            id: 'kettu-scope',
            method: 'setStatus',
            statusKey: 'kettu.model-scope',
            statusText: JSON.stringify({ models: ['example/small-model'] }),
          },
          {
            type: 'extension_ui_request',
            id: 'kettu-nav',
            method: 'setStatus',
            statusKey: NAVIGATE_READY_STATUS,
            statusText: '1',
          },
          {
            type: 'extension_ui_request',
            id: 's-init',
            method: 'setStatus',
            statusKey: 'git',
            statusText: '\x1b[32mmain\x1b[0m',
          },
          {
            type: 'extension_ui_request',
            id: 'w-init',
            method: 'setWidget',
            widgetKey: 'tasks',
            widgetLines: ['\x1b[1mTasks\x1b[0m', '1/3 done'],
            widgetPlacement: 'aboveEditor',
          },
        )
      },
    })
    const { sessionId } = await connection.newSession(cwd)
    const seen = watch()
    connection.register(sessionId, seen.target)

    // Startup status & widget arrive on register(), without internal kettu.* statuses.
    expect(seen.thread().session.extensionUi).toEqual({
      statuses: [{ key: 'git', text: 'main' }],
      widgets: [{ key: 'tasks', lines: ['Tasks', '1/3 done'], placement: 'aboveEditor' }],
    })

    const pi = spawned[0]!
    // Live updates, in-place replacement, belowEditor placement, and unsupported TUI hooks.
    pi.send(
      {
        type: 'extension_ui_request',
        id: 's-update',
        method: 'setStatus',
        statusKey: 'git',
        statusText: 'feat/1837',
      },
      {
        type: 'extension_ui_request',
        id: 'w-below',
        method: 'setWidget',
        widgetKey: 'footer-note',
        widgetLines: ['Watch mode active'],
        widgetPlacement: 'belowEditor',
      },
      {
        type: 'extension_ui_request',
        id: 'title-1',
        method: 'setTitle',
        title: 'Ignored title',
      },
      {
        type: 'extension_ui_request',
        id: 'custom-1',
        method: 'custom',
      },
    )
    await tick()

    expect(seen.thread().session.extensionUi).toEqual({
      statuses: [{ key: 'git', text: 'feat/1837' }],
      widgets: [
        { key: 'tasks', lines: ['Tasks', '1/3 done'], placement: 'aboveEditor' },
        { key: 'footer-note', lines: ['Watch mode active'], placement: 'belowEditor' },
      ],
    })
    // Fire-and-forget: never send extension_ui_response, and keep transcript empty.
    expect(pi.sent('extension_ui_response')).toEqual([])
    expect(seen.entries()).toEqual([])

    // Clearing all keys sets extensionUi back to null.
    pi.send(
      {
        type: 'extension_ui_request',
        id: 's-clear',
        method: 'setStatus',
        statusKey: 'git',
        statusText: undefined,
      },
      {
        type: 'extension_ui_request',
        id: 'w-clear-1',
        method: 'setWidget',
        widgetKey: 'tasks',
        widgetLines: undefined,
      },
      {
        type: 'extension_ui_request',
        id: 'w-clear-2',
        method: 'setWidget',
        widgetKey: 'footer-note',
        widgetLines: [],
      },
    )
    await tick()

    expect(seen.thread().session.extensionUi).toBeNull()
    expect(pi.sent('extension_ui_response')).toEqual([])
  })

  it('isolates extension UI across concurrent Pi sessions and clears on process exit or close', async () => {
    const { connection, spawned, cwd } = await connect({
      script: (pi, index) => {
        pi.state = { ...pi.state, sessionId: `pi-session-${index + 1}` }
      },
    })
    const first = await connection.newSession(cwd)
    const second = await connection.newSession(cwd)
    const seenA = watch()
    const seenB = watch()
    connection.register(first.sessionId, seenA.target)
    connection.register(second.sessionId, seenB.target)

    const piA = spawned[0]!
    const piB = spawned[1]!

    piA.send({
      type: 'extension_ui_request',
      id: 'a1',
      method: 'setStatus',
      statusKey: 'lint',
      statusText: 'Session A: ok',
    })
    piB.send({
      type: 'extension_ui_request',
      id: 'b1',
      method: 'setWidget',
      widgetKey: 'summary',
      widgetLines: ['Session B only'],
    })
    await tick()

    expect(seenA.thread().session.extensionUi).toEqual({
      statuses: [{ key: 'lint', text: 'Session A: ok' }],
      widgets: [],
    })
    expect(seenB.thread().session.extensionUi).toEqual({
      statuses: [],
      widgets: [{ key: 'summary', lines: ['Session B only'], placement: 'aboveEditor' }],
    })

    // Unexpected exit of session A clears only A; B stays untouched.
    piA.exit(1)
    await tick()
    expect(seenA.thread().session.extensionUi).toBeNull()
    expect(seenB.thread().session.extensionUi).toEqual({
      statuses: [],
      widgets: [{ key: 'summary', lines: ['Session B only'], placement: 'aboveEditor' }],
    })

    // Closing session B clears B's live extension UI.
    await connection.closeSession(second.sessionId)
    expect(seenB.thread().session.extensionUi).toBeNull()
  })

  it('keeps hidden sessions silent and resyncs extension UI on target re-registration', async () => {
    const { connection, spawned, cwd } = await connect({
      script: (pi, index) => {
        pi.state = { ...pi.state, sessionId: `pi-s-${index + 1}` }
      },
    })
    const visible = await connection.newSession(cwd)
    const hidden = await connection.newSession(cwd, { hidden: 'side' })
    const seenVisible = watch()
    const seenHidden = watch()
    connection.register(visible.sessionId, seenVisible.target)
    connection.register(hidden.sessionId, seenHidden.target)

    spawned[0]!.send({
      type: 'extension_ui_request',
      id: 'v1',
      method: 'setStatus',
      statusKey: 'mode',
      statusText: 'Watch',
    })
    spawned[1]!.send({
      type: 'extension_ui_request',
      id: 'h1',
      method: 'setStatus',
      statusKey: 'mode',
      statusText: 'Should not show',
    })
    await tick()

    expect(seenVisible.thread().session.extensionUi).toEqual({
      statuses: [{ key: 'mode', text: 'Watch' }],
      widgets: [],
    })
    expect(seenHidden.thread().session.extensionUi).toBeUndefined()

    // A fresh target registering for the same live session receives current extensionUi immediately.
    const reconnected = watch()
    connection.register(visible.sessionId, reconnected.target)
    expect(reconnected.thread().session.extensionUi).toEqual({
      statuses: [{ key: 'mode', text: 'Watch' }],
      widgets: [],
    })
  })
})

describe('Pi subagent RPC', () => {
  it('reads only bounded async status files bound to the requested run under allowed roots', async () => {
    const customRoot = await tempDir()
    const { connection, spawned, cwd } = await connect({
      env: { PI_SUBAGENTS_TEMP_ROOT: customRoot },
    })
    const { sessionId } = await connection.newSession(cwd)
    const seen = watch()
    connection.register(sessionId, seen.target)
    const allowedRoot = await mkdtemp(path.join(os.tmpdir(), 'pi-subagents-rpc-'))
    dirs.push(allowedRoot)
    const defaultRuns = path.join(allowedRoot, 'async-subagent-runs')
    const launchDir = path.join(defaultRuns, 'launch')
    const completedDir = path.join(customRoot, 'async-subagent-runs', 'completion')
    const redirectedDir = path.join(defaultRuns, 'unsafe-dir')
    const linkDir = path.join(defaultRuns, 'unsafe-file')
    const invalid = [
      { id: 'nested', dir: path.join(defaultRuns, 'another-run', 'nested') },
      { id: 'wrong-layout', dir: path.join(allowedRoot, 'unrelated', 'wrong-layout') },
      { id: 'wrong-path', dir: path.join(defaultRuns, 'different-id') },
      { id: 'wrong-json', dir: path.join(defaultRuns, 'wrong-json'), jsonId: 'different-id' },
      {
        id: 'oversized',
        dir: path.join(defaultRuns, 'oversized'),
        padding: 'x'.repeat(512 * 1024),
      },
    ]
    const writeStatus = async (dir: string, status: unknown) => {
      await mkdir(dir, { recursive: true })
      await writeFile(path.join(dir, 'status.json'), JSON.stringify(status))
    }
    await writeStatus(launchDir, {
      runId: 'launch',
      steps: [{ recentTools: [{ tool: 'read', args: 'README.md', endMs: 1950 }] }],
      totalTokens: { input: 25, output: 8, total: 33 },
      totalCost: { inputTokens: 25, outputTokens: 8, costUsd: 0.04 },
    })
    await writeStatus(completedDir, {
      runId: 'completion',
      steps: [
        {
          tokens: { input: 40, output: 10 },
          totalCost: { costUsd: 0.05 },
          recentOutput: ['Earlier output'],
        },
      ],
    })
    const invalidUsage = { totalTokens: { input: 900, output: 0, total: 900 } }
    await Promise.all(
      invalid.map(({ id, dir, jsonId, padding }) =>
        writeStatus(dir, { runId: jsonId ?? id, padding, ...invalidUsage }),
      ),
    )
    await writeStatus(cwd, { runId: 'unsafe-dir', ...invalidUsage })
    await symlink(cwd, redirectedDir, process.platform === 'win32' ? 'junction' : 'dir')
    if (process.platform !== 'win32') {
      const target = path.join(cwd, 'symlink-target.json')
      await writeFile(target, JSON.stringify({ runId: 'unsafe-file', ...invalidUsage }))
      await mkdir(linkDir, { recursive: true })
      await symlink(target, path.join(linkDir, 'status.json'))
      invalid.push({ id: 'unsafe-file', dir: linkDir })
    }
    invalid.push({ id: 'unsafe-dir', dir: redirectedDir })

    const finished = (runId: string, asyncDir: string) => ({
      type: 'message_start',
      message: {
        role: 'custom',
        customType: 'subagent-notify',
        content: [
          'Background task completed: **scout**',
          'Workflow receipt: /tmp/receipt.json',
          '',
          'Scheduled run from **Nightly scan** (schedule nightly).',
          '',
          'Finished',
          '',
          `Retention-managed async directory: ${asyncDir}`,
          '',
          'Parent action: Read the saved results above and resume the already-authorized parent task, or report completion. If approval is required, explicitly ask the user. Do not silently yield, rerun completed work, or infer new authorization.',
        ].join('\n'),
        display: true,
        details: { runs: [{ runId, agent: 'scout', asyncDir, status: 'completed' }] },
      },
    })
    const call = { toolName: 'subagent', toolCallId: 'launch' }
    spawned[0]!.send(
      ...invalid.map(({ id, dir }) => finished(id, dir)),
      { type: 'tool_execution_start', ...call, args: { agent: 'scout', async: true } },
      {
        type: 'tool_execution_end',
        ...call,
        result: { details: { asyncId: 'launch', asyncDir: launchDir } },
      },
      finished('completion', completedDir),
    )
    const current = (id: string) =>
      seen.effects
        .filter((effect) => effect.kind === 'subagent')
        .findLast((effect) => effect.sessionId.endsWith(`:${id}`))
    await until(() => !!current('launch')?.usageSnapshot)
    expect(current('launch')).toMatchObject({
      state: { kind: 'running' },
      usageSnapshot: { tokens: { total: 33 }, cost: { amount: 0.04 } },
      recentSteps: [{ title: 'read', detail: 'README.md' }],
    })
    for (const { id } of invalid) {
      expect(current(id), id).toMatchObject({ state: { kind: 'idle' } })
      expect.soft(current(id)?.usageSnapshot, id).toBeUndefined()
    }
    expect.soft(current('completion')).toMatchObject({
      state: { kind: 'idle', stopReason: 'end_turn' },
      preview: 'Finished',
      output: 'Finished',
    })
    await until(() => !!current('completion')?.usageSnapshot)
    expect(current('completion')).toMatchObject({
      preview: 'Finished',
      usageSnapshot: { tokens: { total: 50 }, cost: { amount: 0.05 } },
    })
  })
  it('consumes raw and malformed subagent widgets before extension UI and settles a cleared snapshot', async () => {
    const { connection, spawned, cwd } = await connect()
    const { sessionId } = await connection.newSession(cwd)
    const seen = watch()
    connection.register(sessionId, seen.target)
    const widget = (widgetKey: string, widgetLines: unknown) => ({
      type: 'extension_ui_request',
      id: widgetKey,
      method: 'setWidget',
      widgetKey,
      widgetLines,
    })
    const snapshot = JSON.stringify({
      kind: 'pi-subagents.async-status-snapshot',
      generatedAt: 9000,
      runs: [
        {
          id: 'job-1',
          kind: 'subagent',
          label: 'Scout',
          state: 'running',
          startedAt: 1000,
          agent: 'scout',
          model: 'example/small-model',
          thinking: 'low',
          activity: { lastActivityAt: 1200, currentTool: 'read', turnCount: 2, toolCount: 3 },
          progressText: 'x'.repeat(450),
        },
      ],
    })
    spawned[0]!.send(
      widget('subagent-fleet-status', ['Fleet status']),
      widget('subagent-async', ['PI_SUBAGENT_ASYNC_JSON:{broken']),
      widget('other-key', [
        `PI_SUBAGENT_ASYNC_JSON:${snapshot.slice(0, 430)}`,
        snapshot.slice(430),
      ]),
      widget('subagent-async', null),
    )
    await tick()
    expect(seen.thread().session.extensionUi).toBeUndefined()
    const effects = seen.effects.filter((effect) => effect.kind === 'subagent')
    expect(effects).toMatchObject([
      {
        sessionId: `pi-subagent:${sessionId}:job-1`,
        startedAt: 1000,
        lastActivityAt: 1200,
        activityLabel: 'read',
        role: 'scout',
        model: 'example/small-model',
        thinking: 'low',
        turnCount: 2,
        toolCount: 3,
        preview: 'x'.repeat(400),
        state: { kind: 'running' },
      },
      {
        sessionId: `pi-subagent:${sessionId}:job-1`,
        state: { kind: 'idle', stopReason: 'end_turn' },
      },
    ])
  })

  it('aliases foreground progress to the final run id and keeps its cumulative final usage', async () => {
    const { connection, spawned, cwd } = await connect()
    const { sessionId } = await connection.newSession(cwd)
    const seen = watch()
    connection.register(sessionId, seen.target)
    const call = { toolName: 'subagent', toolCallId: 'call-1' }
    const usage = { input: 20, output: 8, cacheRead: 3, cacheWrite: 2, cost: 0.04 }
    spawned[0]!.send(
      { type: 'tool_execution_start', ...call, args: { agent: 'scout', task: 'Inspect the tree' } },
      {
        type: 'tool_execution_update',
        ...call,
        partialResult: {
          details: {
            mode: 'single',
            results: [
              {
                agent: 'scout',
                task: '[prompt redacted]',
                usage: { input: 10, output: 1, cost: 0.01 },
              },
            ],
            progress: [
              {
                index: 0,
                agent: 'scout',
                task: '[prompt redacted]',
                status: 'running',
                lastActivityAt: 2000,
                recentOutput: ['Reading files'],
                currentTool: 'read',
                inputTokens: 10,
                outputTokens: 1,
                recentTools: [{ tool: 'read', args: 'README.md', endMs: 1950 }],
              },
            ],
          },
        },
      },
      {
        type: 'tool_execution_end',
        ...call,
        result: {
          details: {
            mode: 'single',
            runId: 'real-1',
            results: [{ agent: 'scout', exitCode: 0, finalOutput: 'Found the entry point', usage }],
          },
        },
      },
      {
        type: 'message_start',
        message: {
          role: 'custom',
          customType: 'subagent-notify',
          content: 'Notification',
          details: {
            runs: [
              {
                runId: 'real-1',
                agent: 'scout',
                status: 'completed',
                summary: 'Found the entry point',
                usage,
              },
            ],
          },
        },
      },
    )
    await tick()
    expect(seen.thread().byId['t:call-1']).toMatchObject({
      title: 'subagent - scout',
      content: [{ type: 'markdown', markdown: expect.stringContaining('Found the entry point') }],
    })
    const effects = seen.effects.filter((effect) => effect.kind === 'subagent')
    expect(new Set(effects.map((effect) => effect.sessionId)).size).toBe(1)
    expect(effects[0]).toMatchObject({
      lastActivityAt: 2000,
      preview: 'Reading files',
      state: { kind: 'running' },
      prompt: 'Inspect the tree',
      recentSteps: [{ id: 'read:1950', title: 'read', detail: 'README.md', status: 'completed' }],
      usageSnapshot: { tokens: { total: 11 }, cost: { amount: 0.01, currency: 'USD' } },
    })
    expect(effects.at(-1)).toMatchObject({
      state: { kind: 'idle', stopReason: 'end_turn', tokens: null },
      usageSnapshot: { tokens: { total: 33 }, cost: { amount: 0.04, currency: 'USD' } },
    })
  })

  it('keeps one background child between turns and settles it on the custom wake message', async () => {
    const { connection, spawned, cwd } = await connect()
    const { sessionId } = await connection.newSession(cwd)
    const pi = spawned[0]!
    const call = { toolName: 'subagent', toolCallId: 'launch-1' }
    pi.send(
      { type: 'agent_start' },
      {
        type: 'tool_execution_start',
        ...call,
        args: { agent: 'scout', task: 'Check tests', async: true },
      },
      {
        type: 'tool_execution_end',
        ...call,
        result: { details: { mode: 'single', asyncId: 'job-1', results: [] } },
      },
      { type: 'agent_settled' },
      {
        type: 'extension_ui_request',
        method: 'setWidget',
        id: 'subagent-async',
        widgetKey: 'subagent-async',
        widgetLines: [
          `PI_SUBAGENT_ASYNC_JSON:${JSON.stringify({
            kind: 'pi-subagents.async-status-snapshot',
            runs: [
              {
                id: 'job-1',
                kind: 'subagent',
                state: 'running',
                activity: { lastActivityAt: 4000 },
              },
            ],
          })}`,
        ],
      },
    )
    await tick()
    const seen = watch()
    connection.register(sessionId, seen.target)
    const effects = () => seen.effects.filter((effect) => effect.kind === 'subagent')
    await until(() => effects().at(-1)?.lastActivityAt === 4000)
    expect(seen.effects).toContainEqual(
      expect.objectContaining({ kind: 'agentTurn', phase: 'ended' }),
    )
    expect(connection.reportsBack).toBe(true)
    expect(effects().at(-1)).toMatchObject({
      sessionId: `pi-subagent:${sessionId}:job-1`,
      prompt: 'Check tests',
      state: { kind: 'running' },
    })

    const message = {
      role: 'custom',
      customType: 'subagent-notify',
      content: 'Notification',
      details: { runs: [{ runId: 'job-1', status: 'completed', summary: 'Tests passed' }] },
    }
    pi.send({ type: 'message_start', message }, { type: 'message_end', message })
    await until(() => effects().at(-1)?.state?.kind === 'idle')
    expect(new Set(effects().map((effect) => effect.sessionId))).toEqual(
      new Set([`pi-subagent:${sessionId}:job-1`]),
    )
    expect(effects().filter((effect) => effect.state?.kind === 'idle')).toEqual([
      expect.objectContaining({
        output: 'Tests passed',
        state: { kind: 'idle', stopReason: 'end_turn', error: null, tokens: null },
      }),
    ])
  })

  it('settles a child when its Pi process exits', async () => {
    const { connection, spawned, cwd } = await connect()
    const { sessionId } = await connection.newSession(cwd)
    const seen = watch()
    connection.register(sessionId, seen.target)
    const pi = spawned[0]!
    const call = { toolName: 'subagent', toolCallId: 'launch-1' }
    pi.send(
      { type: 'tool_execution_start', ...call, args: { agent: 'scout', task: 'Check tests' } },
      {
        type: 'tool_execution_end',
        ...call,
        result: { details: { asyncId: 'job-1', results: [] } },
      },
    )
    const effects = () => seen.effects.filter((effect) => effect.kind === 'subagent')
    await until(() => effects().at(-1)?.state?.kind === 'running')
    pi.exit(1)
    await until(() => effects().at(-1)?.state?.kind === 'idle')
    expect(effects().at(-1)?.state).toMatchObject({ stopReason: 'cancelled' })
  })
})

describe('Pi enforced permission gate for Routines and workflow steps', () => {
  it('keeps extensions enabled, loads the gate, passes nonce/autoAllow, and rejects Pi < 1.0.0', async () => {
    const oldPi = await connect({ version: '0.99.0' })
    expect(oldPi.connection.allowsKettuTools).toBe(false)
    await expect(
      oldPi.connection.newSession(oldPi.cwd, { enforcePermissions: true }),
    ).rejects.toThrow(/1\.0\.0/)
    expect(oldPi.spawned).toHaveLength(0)

    const { connection, spawned, cwd } = await connect({ version: '1.5.2' })
    expect(connection.allowsKettuTools).toBe(true)
    const kettuServer: McpServer = {
      type: 'http',
      name: 'kettu',
      url: 'http://127.0.0.1:4100/mcp',
      headers: [],
      autoAllow: ['set_plan', 'report_step'],
    }
    const thirdParty: McpServer = {
      type: 'http',
      name: 'external',
      url: 'https://external.example/mcp',
      headers: [],
      autoAllow: ['dangerous'],
    }
    await connection.newSession(cwd, {
      enforcePermissions: true,
      mcpServers: [kettuServer, thirdParty],
    })
    const { args, env } = spawned[0]!.options
    expect(args).not.toContain('--no-extensions')
    expect(args).not.toContain('builtin:mcp')
    expect(args).not.toContain('builtin:tool-search')
    expect(args).not.toContain('builtin:llama.cpp')
    expect(args[args.indexOf('-e') + 1]).toMatch(/[/\\]extensions[/\\]/)
    expect(env[PERMISSION_GATE_VARIABLE]).toBe('1')
    expect(env[PERMISSION_NONCE_VARIABLE]).toMatch(/^[a-f0-9]{64}$/)
    const autoAllow = JSON.parse(env[PERMISSION_AUTO_ALLOW_VARIABLE]!) as string[]
    expect(autoAllow).toEqual(
      expect.arrayContaining(['tool_search', 'mcp__kettu__set_plan', 'mcp__kettu__report_step']),
    )
    expect(autoAllow.some((name) => name.includes('external'))).toBe(false)
  })

  it('enforces Routine read-only and workflow scopes, blocks escapes/forgeries, and cancels unattended waits cleanly', async () => {
    const { connection, spawned, cwd } = await connect({ version: '1.5.2' })
    const outside = path.join(path.dirname(cwd), 'outside-secret.txt')
    await writeFile(path.join(cwd, 'inside.txt'), 'ok\n')
    await mkdir(path.join(cwd, '.git'), { recursive: true })
    await writeFile(path.join(cwd, '.git', 'config'), '[core]\n')
    await writeFile(outside, 'secret\n')
    await symlink(outside, path.join(cwd, 'escape-link'))

    const opened = await connection.newSession(cwd, { enforcePermissions: true })
    const pi = spawned[0]!
    const nonce = pi.options.env[PERMISSION_NONCE_VARIABLE]!

    let pendingResolve: ((answer: PermissionAnswer) => void) | null = null
    let pendingSignal: AbortSignal | null = null
    const readScope = { level: 'read' as const, web: false }
    const seen = watch((request, signal) => {
      const entry = seen.thread().byId[request.toolEntryId]
      const auto =
        entry?.kind === 'tool'
          ? scopeAnswer(
              readScope,
              cwd,
              {
                toolKind: entry.toolKind,
                locations: entry.locations.map((loc) => loc.path),
                options: request.options,
              },
              process.platform as 'darwin' | 'linux' | 'win32',
            )
          : null
      if (auto) return Promise.resolve({ optionId: auto })
      pendingSignal = signal
      return new Promise<PermissionAnswer>((resolve, reject) => {
        pendingResolve = resolve
        signal.addEventListener('abort', () => reject(signal.reason), { once: true })
      })
    })
    connection.register(opened.sessionId, seen.target)

    const sendGate = (
      id: string,
      toolCallId: string,
      toolName: string,
      input: unknown,
      n = nonce,
    ) =>
      pi.send({
        type: 'extension_ui_request',
        id,
        method: 'confirm',
        title: PERMISSION_TITLE,
        message: JSON.stringify({
          nonce: n,
          toolCallId,
          toolName,
          input,
          parentToolCallId: null,
        }),
      })

    // 1. In-project read (after tool_execution_start) updates the existing entry and auto-allows.
    pi.send({
      type: 'tool_execution_start',
      toolCallId: 'call-read',
      toolName: 'read',
      args: { path: 'inside.txt' },
    })
    sendGate('req-read', 'call-read', 'read', { path: 'inside.txt' })
    await vi.waitFor(() =>
      expect(pi.sent('extension_ui_response')).toContainEqual({
        type: 'extension_ui_response',
        id: 'req-read',
        confirmed: true,
      }),
    )
    expect(seen.entries().filter((e) => e.id === 't:call-read')).toHaveLength(1)

    // 2. Forged permission gate request with wrong nonce is rejected immediately without prompting.
    const askedBeforeForge = seen.asked.length
    sendGate('req-forged', 'call-forge', 'bash', { command: 'whoami' }, 'wrong-nonce')
    await vi.waitFor(() =>
      expect(pi.sent('extension_ui_response')).toContainEqual({
        type: 'extension_ui_response',
        id: 'req-forged',
        confirmed: false,
      }),
    )
    expect(seen.asked).toHaveLength(askedBeforeForge)

    // 3. Symlink escape on read is held out-of-scope; rejecting returns confirmed: false.
    sendGate('req-escape', 'call-escape', 'read', { path: 'escape-link' })
    await vi.waitFor(() => expect(pendingResolve).not.toBeNull())
    pendingResolve!({ optionId: 'reject' })
    pendingResolve = null
    pendingSignal = null
    await vi.waitFor(() =>
      expect(pi.sent('extension_ui_response')).toContainEqual({
        type: 'extension_ui_response',
        id: 'req-escape',
        confirmed: false,
      }),
    )

    // 4. Write in read-only scope waits; cancelling the turn sends cancelled: true without hanging.
    pi.runs.push([{ type: 'agent_start' }])
    const running = connection.prompt(opened.sessionId, [{ type: 'text', text: 'do work' }])
    await vi.waitFor(() => expect(pi.sent('prompt')).toHaveLength(1))
    sendGate('req-write', 'call-write', 'write', { path: 'inside.txt', content: 'mutated' })
    await vi.waitFor(() => expect(pendingSignal).not.toBeNull())
    const writeSignal = pendingSignal!
    await connection.cancel(opened.sessionId)
    expect(writeSignal.aborted).toBe(true)
    await vi.waitFor(() =>
      expect(pi.sent('extension_ui_response')).toContainEqual({
        type: 'extension_ui_response',
        id: 'req-write',
        cancelled: true,
      }),
    )
    expect((await running).stopReason).toBe('cancelled')
    await connection.closeSession(opened.sessionId)
  })

  it('rejects forged __kettu_permission__ dialogs in ordinary sessions where enforcePermissions is off', async () => {
    const { connection, spawned, cwd } = await connect({ version: '1.5.2' })
    const opened = await connection.newSession(cwd)
    const seen = watch()
    connection.register(opened.sessionId, seen.target)
    spawned[0]!.send({
      type: 'extension_ui_request',
      id: 'req-spoof',
      method: 'confirm',
      title: PERMISSION_TITLE,
      message: JSON.stringify({ nonce: 'any', toolCallId: 'c1', toolName: 'bash', input: {} }),
    })
    await vi.waitFor(() =>
      expect(spawned[0]!.sent('extension_ui_response')).toContainEqual({
        type: 'extension_ui_response',
        id: 'req-spoof',
        confirmed: false,
      }),
    )
    expect(seen.asked).toHaveLength(0)
  })
})
