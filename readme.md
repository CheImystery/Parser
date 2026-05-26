Parser:

requireents.txt - библиотеки для работы парсера

config.yaml - параметры подключения к Minio, список RSS-источников и настройки логирования
            - name
              rss_url - источнк rss-лент

minio.exe - сервер
            minio server minio-test --license minio-test\minio.license

1) Запустить minio-сервер
2) Установить зависимости
3) Запустить парсер