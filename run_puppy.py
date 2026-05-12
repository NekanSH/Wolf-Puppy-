"""Wolf Puppy — Entry Point"""
import asyncio, json
from aiohttp import web
import config_puppy as cfg
from puppy import PuppyEngine
from feed import BybitFeed

eng = PuppyEngine()

async def handle_status(request):
    st = eng.status()
    html = f"""<!DOCTYPE html>
<html><head>
<meta charset="utf-8">
<meta http-equiv="refresh" content="30">
<title>Wolf Puppy</title>
<style>
  body{{background:#0d1117;color:#e6edf3;font-family:monospace;padding:2rem}}
  h2{{color:#58a6ff}} .card{{background:#161b22;padding:1rem;border-radius:8px;margin:1rem 0}}
  .big{{font-size:2rem;font-weight:bold;color:#3fb950}}
</style>
</head><body>
<h2>🐺 Wolf Puppy — Scanner</h2>
<div class="card">
  <div class="big">{st['rows']:,}</div>
  <div>строк собрано за {st['hours']}ч</div>
</div>
<div class="card">
  BTC: <b>{st['btc']}</b><br>
  В очереди исходов: {json.dumps(st['pending'])}
</div>
<div class="card">
  Символы: {', '.join(cfg.SYMBOLS)}<br>
  CSV: {cfg.CSV_FILE}<br>
  Интервал: {cfg.KLINE_INTERVAL} мин
</div>
</body></html>"""
    return web.Response(text=html, content_type="text/html")

async def handle_ping(request):
    return web.Response(text="ok")

async def handle_download(request):
    """Скачать текущий CSV."""
    try:
        with open(cfg.CSV_FILE, "rb") as f:
            data = f.read()
        return web.Response(
            body=data,
            content_type="text/csv",
            headers={"Content-Disposition": f"attachment; filename={cfg.CSV_FILE}"}
        )
    except FileNotFoundError:
        return web.Response(text="CSV не готов", status=404)

async def web_server():
    app = web.Application()
    app.router.add_get("/",         handle_status)
    app.router.add_get("/ping",     handle_ping)
    app.router.add_get("/download", handle_download)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", cfg.WEB_PORT)
    await site.start()
    print(f"[WEB] http://0.0.0.0:{cfg.WEB_PORT}")

async def main():
    all_syms = list(cfg.SYMBOLS) + [cfg.BTC_SYMBOL]

    feed = BybitFeed(
        symbols      = all_syms,
        on_candle_close = eng.on_candle,
        on_trade        = eng.on_trade,
        on_orderbook    = eng.on_orderbook,
    )

    print("=" * 50)
    print("  Wolf Puppy — Market Scanner")
    print(f"  Символы: {cfg.SYMBOLS}")
    print(f"  CSV: {cfg.CSV_FILE}")
    print(f"  Признаков: 30+, исходы за 1/2/3/5 свечей")
    print("=" * 50)

    ws_task  = asyncio.create_task(feed.start())
    web_task = asyncio.create_task(web_server())

    try:
        await asyncio.gather(ws_task, web_task)
    except KeyboardInterrupt:
        print("\n[PUPPY] Остановка...")
        await feed.stop()

if __name__ == "__main__":
    asyncio.run(main())
