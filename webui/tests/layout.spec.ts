import { test, expect } from '@playwright/test'
import type { Snapshot } from '../src/types'

test('mobile module navigation opens, switches objects and returns to the desktop split', async ({
  page,
}) => {
  const snapshot: Snapshot = {
    sampled_at_ms: 1700000000000,
    parallelism: 2,
    memory_limit_bytes: 64 * 1024 * 1024,
    modules: Array.from({ length: 12 }, (_, i) => ({
      object: `/module/test-${i}`,
      published: { version: '1', name: `测试模块 ${i}`, description: null },
      lifecycle: { phase: 'staged', replacement: null },
      interfaces: [],
      uses: [],
      subscriptions: [],
      events: [],
      activated: null,
      budget: {
        control_tasks_used: 0,
        notifications_used: 0,
        notification_bytes_used: 0,
        requests_used: 0,
        requests_max: 64,
        input_bytes_used: 0,
        input_bytes_max: 64 * 1024 * 1024,
      },
      queued_next: 0,
    })),
    hosts: [{ object: '/core/runtime', interfaces: [], events: [] }],
    requests: [],
  }
  await page.route('**/api/session', (route) => route.fulfill({ status: 204 }))
  await page.route('**/api/inspect/events', (route) =>
    route.fulfill({
      contentType: 'text/event-stream',
      body: `event: snapshot\ndata: ${JSON.stringify(snapshot)}\n\n`,
    }),
  )
  await page.route('**/api/modules/packages', (route) => route.fulfill({ json: [] }))
  await page.setViewportSize({ width: 320, height: 640 })
  await page.goto('/')

  const toggle = page.getByRole('button', { name: '模块', exact: true })
  const drawer = page.getByRole('dialog', { name: '模块导航' })
  const close = drawer.getByRole('button', { name: '关闭模块导航' })
  const separator = page.getByRole('separator', { name: '模块侧栏宽度' })
  const selected = page.locator('.object-path')
  await expect(selected).toHaveText('/module/test-0')
  await expect(separator).toBeHidden()
  await expect(toggle).toHaveAttribute('aria-expanded', 'false')
  await expect(drawer).toBeHidden()

  await toggle.click()
  await expect(drawer).toBeVisible()
  await expect(close).toBeFocused()
  expect(
    await drawer.locator('.sidebar-objects').evaluate((el) => el.scrollHeight),
  ).toBeGreaterThan(await drawer.locator('.sidebar-objects').evaluate((el) => el.clientHeight))
  const search = drawer.getByLabel('搜索模块')
  await search.fill('测试模块 11')
  await drawer.getByRole('button', { name: /测试模块 11/ }).click()
  await expect(drawer).toBeHidden()
  await expect(selected).toHaveText('/module/test-11')

  await toggle.click()
  await expect(search).toHaveValue('测试模块 11')
  await search.clear()
  await drawer.getByRole('button', { name: /\/core\/runtime/ }).click()
  await expect(selected).toHaveText('/core/runtime')
  await expect(drawer).toBeHidden()

  await toggle.click()
  await page.keyboard.press('Escape')
  await expect(toggle).toHaveAttribute('aria-expanded', 'false')
  await toggle.click()
  await page.mouse.click(310, 100)
  await expect(drawer).toBeHidden()

  await toggle.click()
  await drawer.getByRole('button', { name: '本地包' }).click()
  await expect(drawer).toBeHidden()
  const packages = page.getByRole('dialog', { name: '本地包' })
  await expect(packages).toBeVisible()
  await packages.getByRole('button', { name: '关闭模块管理' }).click()

  await toggle.click()
  await page.setViewportSize({ width: 1280, height: 720 })
  await expect(drawer).toBeHidden()
  await expect(toggle).toBeHidden()
  await expect(page.locator('.split-leading .object-button[aria-current]')).toContainText(
    '/core/runtime',
  )
  await separator.focus()
  await page.keyboard.press('ArrowRight')
  await expect(separator).toHaveAttribute('aria-valuenow', '240')
})

test('desktop panes resize and remember widths; array fields remain typed', async ({ page }) => {
  await page.goto('/')
  await page.getByLabel('管理口令').fill(process.env.FOREST_TEST_WEB_PASSWORD || 'admin')
  await page.getByRole('button', { name: '进入调试台' }).click()
  await expect(page.locator('.connection.live')).toBeVisible()
  const snapshot = await page.request.get('/api/inspect/snapshot').then((r) => r.json())
  test.skip(
    !snapshot.modules.some((m: { object: string }) => m.object === '/module/agent'),
    'Agent settings are used for this check.',
  )
  await page.setViewportSize({ width: 1280, height: 720 })
  async function configuration() {
    await page
      .locator('.object-button code')
      .filter({ hasText: /^\/module\/agent$/ })
      .click()
    await page.getByRole('button', { name: '配置表', exact: true }).click()
    await page.locator('.config-key').filter({ hasText: '/settings' }).click()
  }
  await configuration()
  const sidebar = page.getByRole('separator', { name: '模块侧栏宽度' })
  const keys = page.getByRole('separator', { name: '配置列表宽度' })
  async function drag(handle: typeof sidebar, delta: number) {
    const box = (await handle.boundingBox())!
    await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2)
    await page.mouse.down()
    await page.mouse.move(box.x + box.width / 2 + delta, box.y + box.height / 2, { steps: 8 })
    await page.mouse.up()
  }
  await sidebar.dblclick()
  await keys.dblclick()
  await drag(sidebar, 60)
  await drag(keys, 75)
  await expect(sidebar).toHaveAttribute('aria-valuenow', '290')
  await expect(keys).toHaveAttribute('aria-valuenow', '305')
  await page.reload()
  await expect(page.locator('.connection.live')).toBeVisible()
  await configuration()
  await expect(sidebar).toHaveAttribute('aria-valuenow', '290')
  await expect(keys).toHaveAttribute('aria-valuenow', '305')
  await keys.focus()
  await page.keyboard.press('ArrowLeft')
  await expect(keys).toHaveAttribute('aria-valuenow', '295')
  await sidebar.dblclick()
  await keys.dblclick()
  await expect(sidebar).toHaveAttribute('aria-valuenow', '230')
  await expect(keys).toHaveAttribute('aria-valuenow', '230')
  await expect(page.locator('.config-key > span')).toHaveCount(0)

  const object = '/module/agent'
  const key = '/settings'
  const valueUrl = `/api/inspect/config-value?${new URLSearchParams({ object, key })}`
  const original = await page.request.get(valueUrl).then((r) => r.text())
  try {
    await page.getByRole('button', { name: '编辑', exact: true }).click()
    const items = page.getByRole('textbox', { name: /^allowed_groups \d+$/ })
    await expect(items.first()).toBeVisible()
    const count = await items.count()
    for (const item of await items.all()) expect(await item.inputValue()).toMatch(/^\d+$/)
    await page.getByRole('button', { name: '添加一项', exact: true }).click()
    await expect(items).toHaveCount(count + 1)
    await items.last().fill('123')
    await page
      .getByRole('button', { name: `删除 allowed_groups ${count + 1}`, exact: true })
      .click()
    await expect(items).toHaveCount(count)
    await keys.focus()
    await page.keyboard.press('End')
    await expect(keys).toHaveAttribute('aria-valuenow', '520')
    const labelBox = (await page
      .locator('.config-field-label')
      .filter({ hasText: /^allowed_groups$/ })
      .boundingBox())!
    const listBox = (await page.locator('.config-list').boundingBox())!
    expect(Math.abs(labelBox.x - listBox.x)).toBeLessThan(2)
    await keys.dblclick()
    await expect(page.locator('.config-field-label').filter({ hasText: /^bot_name$/ })).toHaveCount(
      1,
    )
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true)
    expect(await page.evaluate(() => document.documentElement.scrollHeight <= innerHeight)).toBe(
      true,
    )
    await page.screenshot({ path: 'test-results/config-layout-1280.png' })
    await page.getByRole('button', { name: '保存', exact: true }).click()
    await expect(page.locator('.config-editor')).toHaveCount(0)
    expect((await page.request.get(valueUrl).then((r) => r.text())) === original).toBe(true)
  } finally {
    const restored = await page.request.post('/api/config/set', {
      data: { object, key, value: original },
    })
    expect(restored.status()).toBe(204)
  }
})
