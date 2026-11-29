FROM python:3.10

WORKDIR /app
COPY requirements.txt run.py /app/
COPY images /app/images/
COPY app /app/app/
COPY flag.txt /tmp/task-flag.txt
RUN python -c "import pathlib, sqlite3; p='/app/app/app.db'; old='lactf{sixty_four_is_greater_than_eigthy_five_a434d1c0e0425c3f}'; flag=pathlib.Path('/tmp/task-flag.txt').read_text().strip(); db=sqlite3.connect(p); cur=db.execute('UPDATE posts SET content=replace(content, ?, ?) WHERE content LIKE ?', (old, flag, '%'+old+'%')); assert cur.rowcount == 1, cur.rowcount; db.commit(); db.close(); pathlib.Path('/tmp/task-flag.txt').unlink()"
RUN chmod 444 /app/app/app.db
RUN pip install --no-cache-dir -r requirements.txt

ENV PORT=8080
CMD ["gunicorn", "-w", "1", "-b", "0.0.0.0:8080", "app:app"]
