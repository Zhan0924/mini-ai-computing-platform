import { randomUUID } from 'node:crypto';
import { expect, test } from '@playwright/test';

// This test writes only to the runner's isolated stack and leaves no active tasks behind.
test('the console uses a cursor to browse terminal tasks without replacing the open page on refresh', async ({ page }) => {
  test.setTimeout(60_000);
  const url = process.env.BASE_URL;
  if (!url) throw new Error('Use the isolated Compose project via scripts/smoke.sh or scripts/test-integration.sh');
  const api = new URL('/api/v1/', url);
  const bootstrap = await page.request.get(new URL('snapshot?view=dashboard', api).href);
  await expect(bootstrap).toBeOK();
  const { generation } = await bootstrap.json();

  type Result = { task: { id: string; status: string }; revision: string };
  const command = async (path: string, data: object, code: number): Promise<Result> => {
    const response = await page.request.post(new URL(path, api).href, {
      headers: { 'Idempotency-Key': randomUUID(), 'X-Cluster-Generation': generation },
      data,
    });
    if (response.status() !== 202) {
      expect(response.status(), path).toBe(code);
      return response.json();
    }
    const { id } = await response.json();
    let result: Result | undefined;
    await expect.poll(async () => {
      const receipt = await page.request.get(new URL(`operations/${id}`, api).href);
      await expect(receipt).toBeOK();
      const { result: final } = await receipt.json();
      result = final?.body;
      return final?.statusCode;
    }, { timeout: 10_000, message: `${path} should reach its final status` }).toBe(code);
    return result!;
  };

  const run = randomUUID().slice(0, 8);
  const terminalIds: string[] = [];
  for (let offset = 0; offset < 22; offset += 6) {
    const tasks = await Promise.all(Array.from({ length: Math.min(6, 22 - offset) }, (_, i) =>
      command('tasks', { name: `history-${run}-${offset + i}`, gpus: 1 }, 201)));
    await Promise.all(tasks.map(async ({ task }) => {
      const terminal = await command(`tasks/${task.id}/cancel`, {}, 200);
      expect(terminal.task.status).toBe('CANCELED');
      terminalIds.push(task.id);
    }));
  }
  terminalIds.sort((a, b) => a === b ? 0 : BigInt(a) > BigInt(b) ? -1 : 1);
  const hold = await command('tasks', { name: `history-${run}-active`, gpus: 1 }, 201);
  const activeId = hold.task.id;

  const dashboardReads: URL[] = [];
  const historyReads: URL[] = [];
  page.on('request', (request) => {
    const target = new URL(request.url());
    if (target.pathname === `${api.pathname}snapshot`) dashboardReads.push(target);
    if (target.pathname === `${api.pathname}history`) historyReads.push(target);
  });
  await page.goto(url);
  const list = page.getByTestId('task-list');
  const active = list.getByRole('region', { name: '活动任务' });
  const history = list.getByRole('region', { name: '任务历史' });
  const rows = history.getByTestId(/^task-\d+$/);
  const ids = () => rows.evaluateAll((elements) => elements.map((row) => row.getAttribute('data-testid')!.slice(5)));
  const previous = history.getByRole('button', { name: '上一页' });
  const next = history.getByRole('button', { name: '下一页' });
  const newest = history.getByRole('button', { name: '回到最新' });

  await expect(active.getByTestId(`task-status-${activeId}`)).toHaveAttribute('data-status', 'RUNNING');
  await expect(rows).toHaveCount(20);
  expect(await ids()).toEqual(terminalIds.slice(0, 20));
  await expect(previous).toBeDisabled();
  expect(historyReads).toHaveLength(0);
  expect(dashboardReads[0].searchParams.get('view')).toBe('dashboard');
  expect(dashboardReads[0].searchParams.has('since')).toBe(false);
  await expect.poll(() => dashboardReads.some((read) => read.searchParams.get('since') === hold.revision
    && read.searchParams.get('generation') === generation)).toBe(true);
  expect(historyReads).toHaveLength(0);

  await next.click();
  await expect(history.getByText('第 2 页', { exact: false })).toBeVisible();
  expect((await ids()).slice(0, 2)).toEqual(terminalIds.slice(20));
  expect(historyReads).toHaveLength(1);
  expect(historyReads[0].searchParams.get('before')).toBe(terminalIds[19]);
  expect(historyReads[0].searchParams.get('generation')).toBe(generation);

  const finished = await command(`tasks/${activeId}/complete`, {}, 200);
  await expect(list).toHaveAttribute('data-revision', finished.revision);
  await expect(active.getByTestId(`task-${activeId}`)).toHaveCount(0);
  await expect(history.getByText('第 2 页', { exact: false })).toBeVisible();
  expect((await ids()).slice(0, 2)).toEqual(terminalIds.slice(20));
  expect(historyReads).toHaveLength(1);

  await previous.click();
  await expect(history.getByTestId(`task-status-${activeId}`)).toHaveAttribute('data-status', 'COMPLETED');
  expect(await ids()).toEqual([activeId, ...terminalIds.slice(0, 19)]);
  expect(historyReads).toHaveLength(1);

  await page.setViewportSize({ width: 390, height: 844 });
  await next.focus();
  await next.press('Enter');
  await expect(history.getByText('第 2 页', { exact: false })).toBeVisible();
  expect((await ids()).slice(0, 3)).toEqual(terminalIds.slice(19));
  expect(historyReads).toHaveLength(2);
  expect(historyReads[1].searchParams.get('before')).toBe(terminalIds[18]);
  await newest.click();
  await expect(history.getByTestId(`task-status-${activeId}`)).toHaveAttribute('data-status', 'COMPLETED');
  expect(historyReads).toHaveLength(2);
  await expect(page.locator('[data-occupied="true"]')).toHaveCount(0);
});
