# Wolf Puppy — Deploy на Render

## Отдельный сервис (не трогает основной Wolf)

### Render Settings:
- **Build Command:** `pip install -r requirements.txt`
- **Start Command:** `python run_puppy.py`
- **Environment:** Python 3
- **Port:** 8080 (авто)

### Keepalive:
Добавь URL щенка в твой keepalive сайт:
`https://wolf-puppy.onrender.com/ping`

### Скачать данные:
Зайди на `https://wolf-puppy.onrender.com/download`
CSV скачается прямо в браузере.

### Что собирает:
- ~30 признаков на каждой 5-минутной свече
- 4 символа × ~288 свечей/сутки = ~1150 строк/день
- Через неделю: ~8000 строк с реальными исходами
- Через месяц: ~35000 строк — достаточно для анализа
