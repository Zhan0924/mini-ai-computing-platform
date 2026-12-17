import { expect, test } from '@playwright/test';

test('a full cluster admits the oldest waiting task when a node is released', async ({ page }) => {
  const url = process.env.BASE_URL;
  if (!url) throw new Error('Use the isolated Compose project via scripts/smoke.sh');
  await page.goto(url);
  const list = page.getByTestId('task-list');
  const slot = (node: string, index: number) => page.getByTestId(`slot-node-${node}-${index}`);
  await expect(slot('a', 0)).toHaveAttribute('data-occupied', 'false');
  const submit = async (name: string, gpus: number, state: string) => {
    await page.getByLabel('任务名称').fill(name);
    await page.getByLabel('GPU 数量').fill(String(gpus));
    await page.getByLabel('运行时长（秒）').fill('');
    await page.getByRole('button', { name: '提交任务' }).click();
    const row = list.getByTestId(/^task-\d+$/).filter({ hasText: name });
    await expect(row.getByTestId(/^task-status-/)).toHaveAttribute('data-status', state);
    return row;
  };
  const train = await submit('browser-train', 4, 'RUNNING');
  const infer = await submit('browser-infer', 2, 'RUNNING');
  const wait = await submit('browser-preview', 1, 'QUEUED');
  for (const [node, n] of [['a', 4], ['b', 2]] as const) {
    for (let i = 0; i < n; i++) await expect(slot(node, i)).toHaveAttribute('data-occupied', 'true');
  }
  await train.getByRole('button', { name: /完成/ }).click();
  await expect(wait.getByTestId(/^task-status-/)).toHaveAttribute('data-status', 'RUNNING');
  const id = (await wait.getAttribute('data-testid'))!.slice(5);
  await expect(slot('a', 0)).toHaveAttribute('data-task-id', id);
  await page.reload();
  await expect(slot('a', 0)).toHaveAttribute('data-task-id', id);
  await page.setViewportSize({ width: 390, height: 844 });
  for (const row of [wait, infer]) {
    await row.getByRole('button', { name: /取消/ }).click();
    await expect(row.getByTestId(/^task-status-/)).toHaveAttribute('data-status', 'CANCELED');
  }
  await expect(page.locator('[data-occupied="true"]')).toHaveCount(0);
});
