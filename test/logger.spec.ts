import { JsonLogger } from '../src/common/logger';

describe('JsonLogger', () => {
  let lines: Record<string, unknown>[];
  let spy: jest.SpyInstance;
  beforeEach(() => {
    lines = [];
    spy = jest.spyOn(process.stdout, 'write').mockImplementation((chunk) => {
      lines.push(JSON.parse(String(chunk)) as Record<string, unknown>);
      return true;
    });
  });
  afterEach(() => spy.mockRestore());

  const logger = new JsonLogger('worker', 'w-1', 'log');

  it('writes one JSON line carrying process identity', () => {
    logger.info('worker ready', { poolMax: 1 }, 'Worker');
    expect(lines).toEqual([
      {
        time: expect.any(String),
        level: 'log',
        process: 'worker',
        instance: 'w-1',
        pid: process.pid,
        context: 'Worker',
        msg: 'worker ready',
        poolMax: 1,
      },
    ]);
  });

  it('accepts the shapes Nest and the CLIs use', () => {
    logger.log('mapped route', 'RouterExplorer');
    logger.error({ msg: 'run failed', code: 7 });
    logger.error('boom', 'Error: boom\n    at x (y.js:1:1)', 'Ctx');
    logger.error(new Error('kaput'), 'Ctx');

    expect(lines[0]).toMatchObject({ msg: 'mapped route', context: 'RouterExplorer' });
    expect(lines[1]).toMatchObject({ level: 'error', msg: 'run failed', code: 7 });
    expect(lines[2]).toMatchObject({ msg: 'boom', context: 'Ctx', stack: expect.stringContaining('at x') });
    expect(lines[3]).toMatchObject({ msg: 'kaput', context: 'Ctx', err: { name: 'Error', message: 'kaput' } });
  });

  it('drops lines below the configured level', () => {
    const quiet = new JsonLogger('api', 'a', 'warn');
    quiet.log('noise');
    quiet.debug('noise');
    quiet.warn('kept');
    expect(lines.map((l) => l.msg)).toEqual(['kept']);
  });
});
