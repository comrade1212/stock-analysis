# static/vendor

로컬 실행(인터넷 CDN 없이도 화면 표시)을 위해 프런트엔드 라이브러리를 저장소에 포함한다.

| 파일 | 출처 |
|---|---|
| `chart.umd.min.js` | Chart.js v4.4.0 (npm `chart.js@4.4.0` 의 `dist/chart.umd.js`, MIT) |
| `tailwind.css` | Tailwind CSS v3 로 `static/index.html` 에서 쓰는 클래스만 빌드 (MIT) |

`static/index.html` 에 **새 Tailwind 클래스를 추가하면** CSS 를 다시 빌드해야 반영된다:

```bash
printf '@tailwind base;\n@tailwind components;\n@tailwind utilities;\n' > /tmp/in.css
npx tailwindcss@3 -i /tmp/in.css --content static/index.html -o static/vendor/tailwind.css --minify
```
