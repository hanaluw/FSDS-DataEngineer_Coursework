# Git Workflow Note — FSDS-DataEngineer_Coursework

## Branch
- Luôn dùng: `main` (đã set upstream, không cần đổi)

## Push bình thường (file/folder mới, sửa code)
```bash
cd ~/Documents/FSDS/DE/coursework

git status                    # xem thay đổi/file mới
git add .                     # add tất cả
git commit -m "Add: mô tả ngắn gọn"
git push
```

Chỉ add file/folder cụ thể (không phải toàn bộ):
```bash
git add path/to/file.py path/to/new_folder/
git commit -m "Add: mô tả"
git push
```

## Trước khi commit — kiểm tra tránh add nhầm file nặng
```bash
git status
git diff --cached --stat      # xem danh sách + dung lượng file sắp commit
```

Nếu có folder data nặng mới (.parquet, .jsonl, .jar, checkpoint...):
```bash
echo "ten_folder_moi/data/" >> .gitignore
```
→ thêm vào `.gitignore` **trước khi** `git add`.

## Khi nào mới cần `--force`
- KHÔNG dùng cho công việc hàng ngày.
- Chỉ dùng khi sửa lại lịch sử git cũ (vd: dùng `git filter-repo` để xóa file nặng khỏi lịch sử) — lúc đó lịch sử local và remote lệch gốc, cần force để đồng bộ.
- Sau khi force xong 1 lần, quay lại workflow bình thường ở trên (không force nữa).

## Ghi nhớ
- File data thật (parquet, Kafka runtime data, jsonl lớn, jar) → KHÔNG commit, cho vào `.gitignore`.
- Kiểm tra thư mục con không bị lỡ có `.git` riêng (submodule ẩn) gây lỗi track sai:
```bash
find . -name ".git" -type d
```
