FROM python:3.12-slim-bullseye
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
RUN python -c "from pathlib import Path; p=Path('app.py'); s=p.read_text(); old='lactf{1_sp0773d_z_t0k3ns_4v3rywh3r3}'; flag=Path('flag.txt').read_text().strip(); assert s.count(old)==1; p.write_text(s.replace(old,flag))"
CMD [ "gunicorn", "-w", "4", "app:app", "-b", "0.0.0.0:5000" ]