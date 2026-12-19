"""Serveur local PayTanja. Arrêt par Ctrl+C, sans service persistant."""
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
import json,subprocess,threading,time
import argparse,os,re,sys,tarfile,tempfile
from suite.defense import isolated

ROOT=Path(__file__).resolve().parents[1]
HOST='127.0.0.1'
PORT=8765
snapshot=(0,None)


def dashboard(jury=None):
    html=(ROOT/'resultats/PayTanja.html').read_text(encoding='utf-8')
    if jury:
        topic=isolated(jury)+'-alert'
        # Seul le sélecteur en direct change. Conserver les mesures historiques.
        html=html.replace('value="ptdemo261218203850b25-alert"',f'value="{topic}"')
        html=html.replace("selected='ptdemo261218203850b25-alert'",f"selected='{topic}'")
        html=html.replace("Démonstration · essai Spark",f"Soutenance · {jury}")
    return html.encode('utf-8')


def current():
    at,data=snapshot
    age=time.monotonic()-at
    return dict(online=data is not None and age<9,age=round(age,1) if data else None,data=data if age<9 else None)


class Page(BaseHTTPRequestHandler):
    def log_message(self,*args):pass
    def do_GET(self):
        if self.headers.get('Host') not in (f'{HOST}:{PORT}',f'localhost:{PORT}') or self.headers.get('Sec-Fetch-Site')=='cross-site':
            self.send_error(403)
            return
        if self.path=='/':
            body=dashboard(self.server.jury)
            kind='text/html'
        elif self.path=='/api/live':
            body=json.dumps(current()).encode()
            kind='application/json'
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header('Content-Type',kind+'; charset=utf-8')
        self.send_header('X-Frame-Options','DENY')
        self.send_header('Cache-Control','no-store')
        self.send_header('Content-Security-Policy',"default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'")
        self.send_header('Content-Length',str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def main():
    global snapshot
    parser=argparse.ArgumentParser()
    modes=parser.add_mutually_exclusive_group()
    modes.add_argument('--services',action='store_true')
    modes.add_argument('--jury',type=isolated,help="Identifiant affiché par defense.sh")
    args=parser.parse_args()
    target=os.getenv("PAYTANJA_SSH") or input("SSH (utilisateur@hote) > ").strip()
    if not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]*@[a-zA-Z0-9][a-zA-Z0-9.-]*",target):
        raise SystemExit("Adresse SSH invalide")
    http=ThreadingHTTPServer((HOST,PORT),Page)
    http.jury=args.jury
    threading.Thread(target=http.serve_forever,daemon=True).start()
    view='demo' if args.jury else 'direct'
    print(f'PayTanja   http://{HOST}:{PORT}/#{view}   |   Ctrl+C pour fermer')
    try:
        while True:
            deploy=args.services
            with (tempfile.TemporaryFile() if deploy else (ROOT/'suite/monitor.py').open('rb')) as script:
                remote='cd ~/PayTanja && .venv/bin/python -u -'
                if args.jury:
                    remote+=' '+args.jury
                if deploy:
                    with tarfile.open(fileobj=script,mode='w') as archive:
                        for f in (ROOT/'suite').glob('*'):
                            if f.suffix in ('.sh','.py','.java'):
                                archive.add(f,'suite/'+f.name)
                    script.seek(0)
                    remote='cd ~/PayTanja || exit 1; tar xf - || exit 1; (bash suite/online.sh verification || echo ECHEC) >&2 </dev/null & exec .venv/bin/python -u -m suite.monitor'
                proc=subprocess.Popen(['ssh','-T','-o','StrictHostKeyChecking=yes','-o','ConnectTimeout=15',
                    '-o','ServerAliveInterval=10','-o','ServerAliveCountMax=2','--',target,
                    remote],stdin=script,stdout=subprocess.PIPE,stderr=subprocess.PIPE if deploy else None)
                if deploy:
                    def trace(pipe):
                        with (ROOT/'ServicesPayTanja.log').open('ab') as log:
                            for raw in pipe:
                                log.write(raw)
                                log.flush()
                                print(raw.decode('ascii','replace').strip())
                    threading.Thread(target=trace,args=(proc.stderr,),daemon=True).start()
                try:
                    for line in proc.stdout:
                        try:
                            data=json.loads(line)
                            if 'feeds' in data:
                                if snapshot[1] is None:print('Ubuntu connecte. Garder cette fenetre ouverte.')
                                snapshot=(time.monotonic(),data)
                        except ValueError:continue
                finally:
                    snapshot=(0,None)
                    if proc.poll() is None:proc.terminate()
                    proc.wait()
            input('SSH interrompu. Entree pour reconnecter, Ctrl+C pour quitter. ')
    except (KeyboardInterrupt,EOFError):
        pass
    finally:
        http.shutdown()
        http.server_close()


if __name__=='__main__':main()
