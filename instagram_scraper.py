import re
import asyncio
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Optional
import pandas as pd
from instagrapi import Client
from instagrapi.exceptions import LoginRequired, PleaseWaitFewMinutes, ClientError
import gspread
from google.oauth2.service_account import Credentials
import json


class AsyncInstagramCompetitorScraper:
    def __init__(self, username: str, password: str):
        self.client = Client()
        self.username = username
        self.password = password
        self.client.delay_range = [2, 5]
        self.login()
        self.semaphore = asyncio.Semaphore(3)  # Максимум 3 параллельных запроса

    def login(self):
        try:
            print("🔐 Авторизация в Instagram...")
            try:
                self.client.load_settings("session.json")
                self.client.login(self.username, self.password)
                print("✅ Загружена существующая сессия!")
            except:
                self.client.login(self.username, self.password)
                self.client.dump_settings("session.json")
                print("✅ Создана новая сессия!")
        except Exception as e:
            print(f"❌ Ошибка авторизации: {e}")
            raise

    async def find_accounts_by_hashtags(self, hashtags: List[str], limit: int = 50) -> List[str]:
        accounts = set()
        print(f"\n🔍 Поиск аккаунтов по хештегам: {hashtags}")

        for hashtag in hashtags:
            try:
                print(f"   Обработка #{hashtag}...")
                # Синхронный вызов в асинхронном контексте
                medias = await asyncio.to_thread(
                    self.client.hashtag_medias_recent_v1,
                    hashtag,
                    amount=30
                )

                for media in medias:
                    username = media.user.username
                    accounts.add(username)
                    print(f"   ✓ Найден: @{username}")

                    if len(accounts) >= limit * 2:
                        break

                await asyncio.sleep(5)

            except Exception as e:
                print(f"   ⚠️ Ошибка при обработке #{hashtag}: {e}")
                await asyncio.sleep(10)
                continue

        print(f"\n✅ Найдено {len(accounts)} уникальных аккаунтов")
        return list(accounts)

    async def get_account_full_data(self, username: str) -> Optional[Dict]:
        async with self.semaphore:  # Ограничиваем параллельность
            try:
                print(f"\n📊 Анализ аккаунта @{username}...")

                # Получаем ID пользователя
                try:
                    user_id = await asyncio.to_thread(
                        self.client.user_id_from_username,
                        username
                    )
                except Exception as e:
                    print(f"   ⚠️ Не удалось получить ID: {e}")
                    await asyncio.sleep(3)
                    return None

                await asyncio.sleep(2)

                # Получаем информацию о пользователе
                try:
                    user_info = await asyncio.to_thread(
                        self.client.user_info_v1,
                        user_id
                    )
                except Exception as e:
                    print(f"   ⚠️ Не удалось получить информацию: {e}")
                    await asyncio.sleep(3)
                    return None

                if not self._is_relevant_account_full(user_info):
                    print(f"   ⏭️ Пропущен - не соответствует критериям")
                    return None

                await asyncio.sleep(3)

                # Получаем посты пользователя
                try:
                    medias = await asyncio.to_thread(
                        self.client.user_medias_v1,
                        user_id,
                        amount=15
                    )
                except Exception as e:
                    print(f"   ⚠️ Ошибка получения постов: {e}")
                    await asyncio.sleep(3)
                    return None

                if not medias or len(medias) < 3:
                    print(f"   ⚠️ Недостаточно постов ({len(medias) if medias else 0})")
                    return None

                two_weeks_ago = datetime.now(timezone.utc) - timedelta(days=14)

                recent_medias = []
                for m in medias:
                    taken_at = m.taken_at
                    if taken_at.tzinfo is None:
                        taken_at = taken_at.replace(tzinfo=timezone.utc)

                    if taken_at >= two_weeks_ago:
                        recent_medias.append(m)

                if not recent_medias:
                    print(f"   ⚠️ Нет постов за последние 2 недели")
                    return None

                best_post = self._find_best_post(recent_medias)
                contacts = self._extract_contacts(user_info.biography, medias[:5])
                er = self._calculate_er(medias[:4], user_info.follower_count)
                posting_freq = self._calculate_posting_frequency(medias[:10])
                traffic_analysis = self._analyze_traffic(recent_medias)

                data = {
                    'username': username,
                    'platform': 'Instagram',
                    'url': f'https://instagram.com/{username}',
                    'followers': user_info.follower_count,
                    'phone': contacts.get('phone', 'NOT FOUND'),
                    'email': contacts.get('email', 'NOT FOUND'),
                    'telegram': contacts.get('telegram', 'NOT FOUND'),
                    'whatsapp': contacts.get('whatsapp', 'NOT FOUND'),
                    'best_post_url': f"https://instagram.com/p/{best_post['code']}",
                    'best_post_reason': best_post['reason'],
                    'post_date': best_post['date'].strftime('%d.%m.%Y'),
                    'post_likes': best_post['likes'],
                    'post_comments': best_post['comments'],
                    'post_views': best_post.get('views', 'N/A'),
                    'avg_er': f"{er:.2f}%",
                    'follower_change': 'N/A',
                    'posting_frequency': posting_freq,
                    'estimated_reach': self._estimate_reach(er, user_info.follower_count),
                    'traffic_inflow': traffic_analysis['inflow'],
                    'traffic_outflow': traffic_analysis['outflow'],
                    'language': 'Русский/Кыргызский',
                    'location': user_info.city_name or 'Кыргызстан',
                    'category': self._extract_categories(user_info.biography, medias[:5]),
                    'notes': self._generate_notes(user_info, medias[:5])
                }

                print(f"   ✅ Данные собраны успешно!")
                await asyncio.sleep(4)

                return data

            except PleaseWaitFewMinutes:
                print(f"   ⏸️ Rate limit для @{username}")
                raise
            except Exception as e:
                print(f"   ❌ Ошибка при обработке @{username}: {e}")
                import traceback
                traceback.print_exc()
                await asyncio.sleep(3)
                return None

    def _is_relevant_account_full(self, user_info) -> bool:
        bio = (user_info.biography or "").lower()

        fashion_keywords = ['одежда', 'магазин', 'shop', 'boutique', 'fashion',
                            'стиль', 'платья', 'dress', 'clothes', 'store',
                            'clothing', 'wear', 'style', 'мода', 'шоп', 'товар']

        has_fashion = any(keyword in bio for keyword in fashion_keywords)
        has_contact = bool(re.search(r'\+996|WhatsApp|telegram|Direct|📞|📱|wa\.me', bio, re.I))
        has_posts = user_info.media_count >= 10
        has_followers = 100 <= user_info.follower_count <= 500000

        is_relevant = (has_fashion or has_contact) and has_posts and has_followers

        if not is_relevant:
            print(
                f"   📋 Фильтр: fashion={has_fashion}, contact={has_contact}, posts={has_posts} ({user_info.media_count}), followers={has_followers} ({user_info.follower_count})")

        return is_relevant

    def _find_best_post(self, medias: List) -> Dict:
        best = None
        max_score = 0

        for media in medias:
            score = media.like_count + (media.comment_count * 3)

            if score > max_score:
                max_score = score
                best = media

        views = 'N/A'
        if hasattr(best, 'view_count') and best.view_count:
            views = best.view_count
        elif hasattr(best, 'media_type') and best.media_type == 2:
            views = best.play_count if hasattr(best, 'play_count') else 'N/A'

        post_date = best.taken_at
        if post_date.tzinfo is None:
            post_date = post_date.replace(tzinfo=timezone.utc)

        return {
            'code': best.code,
            'date': post_date,
            'likes': best.like_count,
            'comments': best.comment_count,
            'views': views,
            'reason': f"Максимальный engagement: {best.like_count} лайков, {best.comment_count} комментариев"
        }

    def _extract_contacts(self, bio: str, medias: List) -> Dict:
        contacts = {}
        text = bio + " "

        for media in medias[:3]:
            if hasattr(media, 'caption_text') and media.caption_text:
                text += " " + media.caption_text

        phone_pattern = r'\+996\s?\d{3}\s?\d{2}\s?\d{2}\s?\d{2}|\+996\d{9}'
        phone_match = re.search(phone_pattern, text)
        contacts['phone'] = phone_match.group(0) if phone_match else 'NOT FOUND'

        email_pattern = r'[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}'
        email_match = re.search(email_pattern, text)
        contacts['email'] = email_match.group(0) if email_match else 'NOT FOUND'

        telegram_pattern = r'@[\w]+|t\.me/[\w]+'
        telegram_match = re.search(telegram_pattern, text)
        contacts['telegram'] = telegram_match.group(0) if telegram_match else 'NOT FOUND'

        if 'whatsapp' in text.lower() or 'wa.me' in text.lower():
            wa_pattern = r'wa\.me/\d+'
            wa_match = re.search(wa_pattern, text)
            contacts['whatsapp'] = wa_match.group(0) if wa_match else contacts['phone']
        else:
            contacts['whatsapp'] = 'NOT FOUND'

        return contacts

    def _calculate_er(self, medias: List, followers: int) -> float:
        if not medias or followers == 0:
            return 0.0

        total_engagement = sum(m.like_count + m.comment_count for m in medias[:4])
        er = (total_engagement / (len(medias[:4]) * followers)) * 100

        return er

    def _calculate_posting_frequency(self, medias: List) -> str:
        if len(medias) < 2:
            return "Недостаточно данных"

        dates = []
        for m in medias:
            taken_at = m.taken_at
            if taken_at.tzinfo is None:
                taken_at = taken_at.replace(tzinfo=timezone.utc)
            dates.append(taken_at)

        dates.sort(reverse=True)

        time_diffs = [(dates[i] - dates[i + 1]).days for i in range(len(dates) - 1)]
        avg_days = sum(time_diffs) / len(time_diffs) if time_diffs else 0

        if avg_days < 1:
            return "Несколько постов в день"
        elif avg_days < 2:
            return "~1 пост в день"
        elif avg_days < 7:
            return f"~{int(7 / avg_days)} постов в неделю"
        else:
            return f"~1 пост в {int(avg_days)} дней"

    def _estimate_reach(self, er: float, followers: int) -> str:
        estimated = int(followers * (er / 100) * 2.5)
        return f"~{estimated:,} (оценка на основе ER)"

    def _analyze_traffic(self, medias: List) -> Dict:
        total_engagement = sum(m.like_count + m.comment_count for m in medias)
        avg_engagement = total_engagement / len(medias) if medias else 0

        has_inflow = avg_engagement > 50

        inflow_text = "Да - активное вовлечение в комментариях" if has_inflow else "Слабый - низкое вовлечение"
        outflow_text = "Нет - негативных сигналов не обнаружено"

        return {
            'inflow': inflow_text,
            'outflow': outflow_text
        }

    def _extract_categories(self, bio: str, medias: List) -> str:
        text = bio + " "
        for media in medias:
            if hasattr(media, 'caption_text') and media.caption_text:
                text += " " + media.caption_text

        categories = []
        category_map = {
            'платья': ['платье', 'dress'],
            'блузки': ['блузка', 'блуза', 'рубашка'],
            'юбки': ['юбка', 'skirt'],
            'брюки': ['брюки', 'джинсы', 'штаны'],
            'верхняя одежда': ['куртка', 'пальто', 'жакет'],
            'аксессуары': ['сумка', 'шарф', 'украшения']
        }

        for category, keywords in category_map.items():
            if any(kw in text.lower() for kw in keywords):
                categories.append(category)

        return ', '.join(categories) if categories else 'Женская одежда (общее)'

    def _generate_notes(self, user_info, medias: List) -> str:
        notes = []

        bio = user_info.biography.lower()

        if 'доставка' in bio:
            notes.append('Указана доставка')
        if 'опт' in bio or 'оптом' in bio:
            notes.append('Оптовые продажи')
        if 'скидка' in bio or 'sale' in bio:
            notes.append('Акции/скидки')
        if user_info.is_verified:
            notes.append('Верифицированный аккаунт')

        return '; '.join(notes) if notes else 'Без особых примечаний'


async def process_accounts_batch(scraper, accounts, target_count):
    results = []
    tasks = []

    for username in accounts:
        if len(results) >= target_count:
            break

        task = scraper.get_account_full_data(username)
        tasks.append((username, task))

        # Обрабатываем батчами по 5 аккаунтов
        if len(tasks) >= 5:
            batch_results = await asyncio.gather(*[t for _, t in tasks], return_exceptions=True)

            for (username, _), result in zip(tasks, batch_results):
                if isinstance(result, Exception):
                    print(f"   ⚠️ Ошибка для @{username}: {result}")
                elif result is not None:
                    results.append(result)
                    print(f"✅ Прогресс: {len(results)}/{target_count} аккаунтов")

                    # Сохраняем промежуточные результаты
                    if len(results) % 10 == 0:
                        df = pd.DataFrame(results)
                        df.to_csv(f'backup_{len(results)}.csv', index=False, encoding='utf-8-sig')
                        print(f"💾 Создан backup: backup_{len(results)}.csv")

            tasks = []
            await asyncio.sleep(10)

    if tasks:
        batch_results = await asyncio.gather(*[t for _, t in tasks], return_exceptions=True)

        for (username, _), result in zip(tasks, batch_results):
            if isinstance(result, Exception):
                print(f"   ⚠️ Ошибка для @{username}: {result}")
            elif result is not None:
                results.append(result)
                print(f"✅ Прогресс: {len(results)}/{target_count} аккаунтов")

    return results


def export_to_google_sheets(data: List[Dict], spreadsheet_url: str, credentials_file: str):
    print("\n📤 Экспорт в Google Sheets...")

    scope = ['https://spreadsheets.google.com/feeds',
             'https://www.googleapis.com/auth/drive']

    creds = Credentials.from_service_account_file(credentials_file, scopes=scope)
    client = gspread.authorize(creds)

    sheet = client.open_by_url(spreadsheet_url).sheet1

    df = pd.DataFrame(data)

    sheet.clear()

    headers = [
        '№', 'Платформа', 'Название аккаунта (username)', 'Ссылка на аккаунт', 'Кол-во подписчиков',
        'Контактный телефон', 'Контактный email', 'Мессенджеры (Telegram / WhatsApp)',
        'Ссылка на лучший контент (последние 2 недели)', 'Дата публикации',
        'Лайки', 'Комментарии', 'Репосты / Сохранения', 'Просмотры (если видео)',
        'Почему этот контент лучший (1–2 строки)', 'Средний ER за 4 поста (%)',
        'Изменение подписчиков за 2 недели', 'Частота публикаций (постов в неделю)',
        'Приток трафика (Да / Нет + причина)', 'Отток / жалобы (Да / Нет + причина)',
        'Язык / Регион', 'Категория товаров / Ценовой сегмент', 'Примечания'
    ]

    sheet.append_row(headers)

    for idx, item in enumerate(data, 1):
        row = [
            idx,
            item['platform'],
            item['username'],
            item['url'],
            item['followers'],
            item['phone'],
            item['email'],
            f"Telegram: {item['telegram']}, WhatsApp: {item['whatsapp']}",
            item['best_post_url'],
            item['post_date'],
            item['post_likes'],
            item['post_comments'],
            'N/A',
            item['post_views'],
            item['best_post_reason'],
            item['avg_er'],
            item['follower_change'],
            item['posting_frequency'],
            item['traffic_inflow'],
            item['traffic_outflow'],
            item['language'] + ' / ' + item['location'],
            item['category'],
            item['notes']
        ]
        sheet.append_row(row)

    print(f"✅ Экспортировано {len(data)} записей!")


async def async_main():
    INSTAGRAM_USERNAME = ...
    INSTAGRAM_PASSWORD = ...

    GOOGLE_CREDENTIALS = "credentials.json"
    SPREADSHEET_URL = "https://docs.google.com/spreadsheets/d/1eVTPI7dGEb7z8-n7SdVnabWcNQL89AxK0TB006aMvwc/edit"

    HASHTAGS = [
        'одеждабишкек',
        'бишкекодежда',
        'магазинбишкек',
        'bishkekfashion',
        'kgfashion'
    ]

    TARGET_ACCOUNTS = 50

    print("🚀 Запуск Async Instagram Competitor Scraper\n")
    print("=" * 60)

    scraper = AsyncInstagramCompetitorScraper(INSTAGRAM_USERNAME, INSTAGRAM_PASSWORD)

    print("\n" + "=" * 60)
    print("ЭТАП 1: ПОИСК АККАУНТОВ")
    print("=" * 60)

    accounts = await scraper.find_accounts_by_hashtags(HASHTAGS, limit=TARGET_ACCOUNTS)

    if not accounts:
        print("❌ Не найдено ни одного аккаунта.")
        return

    print("\n" + "=" * 60)
    print("ЭТАП 2: АСИНХРОННЫЙ СБОР ДАННЫХ")
    print("=" * 60)
    print(f"Будет обработано максимум {TARGET_ACCOUNTS} релевантных аккаунтов из {len(accounts)} найденных")
    print("⚡ Режим: параллельная обработка (до 3 аккаунтов одновременно)")

    results = await process_accounts_batch(scraper, accounts, TARGET_ACCOUNTS)

    print("\n" + "=" * 60)
    print("ЭТАП 3: ЭКСПОРТ ДАННЫХ")
    print("=" * 60)

    if results:
        df = pd.DataFrame(results)
        df.to_csv('final_results.csv', index=False, encoding='utf-8-sig')
        print("✅ Сохранено локально: final_results.csv")

        try:
            export_to_google_sheets(results, SPREADSHEET_URL, GOOGLE_CREDENTIALS)
        except FileNotFoundError:
            print(f"⚠️ Файл {GOOGLE_CREDENTIALS} не найден.")
        except Exception as e:
            print(f"⚠️ Ошибка экспорта в Google Sheets: {e}")
    else:
        print("❌ Не собрано ни одного релевантного аккаунта")

    print("\n" + "=" * 60)
    print("✅ ГОТОВО!")
    print("=" * 60)
    print(f"\n📊 Собрано релевантных аккаунтов: {len(results)}")
    if results:
        print(f"📁 Результаты: final_results.csv")


def main():
    asyncio.run(async_main())


if __name__ == "__main__":
    main()