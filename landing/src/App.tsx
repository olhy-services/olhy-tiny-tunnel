import { Activity, ArrowRight, HardDrive, ShieldCheck } from "lucide-react";
import ApiExplorer from "./ApiExplorer";
import ArchitectureDiagram from "./ArchitectureDiagram";
import BrokerLab from "./BrokerLab";
import CopyButton from "./CopyButton";
import HeroTerminal from "./HeroTerminal";
import SdkTabs from "./SdkTabs";
import Code from "./ui/Code";
import LevelMeter from "./pixel/LevelMeter";
import PixelCanvas from "./pixel/PixelCanvas";
import { footerStroll, mascotDig, partitionTunnels, STAGES, surfaceNight } from "./pixel/scenes";
import "./App.css";

const REPO = "https://github.com/olhy-services/olhy-tiny-tunnel";

const NAV = [
  { href: "#simulador", label: "Simulador" },
  { href: "#arquitetura", label: "Arquitetura" },
  { href: "#api", label: "API" },
  { href: "#sdk", label: "SDKs" },
  { href: "#decisoes", label: "Decisões" },
  { href: "#comparativo", label: "Comparativo" },
];

const SPECS = [
  { label: "Protocolo", value: "HTTP/JSON + WebSocket" },
  { label: "Armazenamento", value: "log append-only + CRC32-C" },
  { label: "Entrega", value: "at-least-once com DLQ" },
  { label: "Deploy", value: "1 binário estático" },
];

const OPS_CARDS = [
  {
    icon: HardDrive,
    tag: "disco",
    title: "Persistência previsível",
    text: "Cada partição é um log append-only em segmentos com índice esparso, CRC32-C por registro e recuperação de cauda parcialmente escrita. Retenção por tempo e/ou tamanho remove segmentos antigos sem parar a escrita.",
    points: ["fsync always, interval (padrão 100 ms) ou never", "purge e retenção por partição", "offsets continuam avançando após purge"],
  },
  {
    icon: Activity,
    tag: "operação",
    title: "Operação sem surpresa",
    text: "Telemetria curta amostrada na leitura — sem goroutine de fundo — mais /metrics no formato Prometheus e /healthz público que vira 503 durante o shutdown.",
    points: ["taxas de publicação/consumo/HTTP e latência p95", "histograma de latência e gauges de WebSocket", "drenagem de WebSocket com evento draining"],
  },
  {
    icon: ShieldCheck,
    tag: "acesso",
    title: "Segurança de verdade",
    text: "Chaves de API com papéis read < write < admin, guardadas como hash SHA-256, comparação em tempo constante, chaves dinâmicas e diário de auditoria das ações administrativas.",
    points: ["rate limit de autenticação por IP", "CORS configurável e headers de segurança", "segredos nunca em texto no disco"],
  },
];

const ADRS: Array<[string, string, string]> = [
  ["0001", "Log append-only segmentado como motor de armazenamento", "0001-log-append-only-segmentado"],
  ["0002", "Entrega at-least-once com visibility timeout e DLQ", "0002-entrega-at-least-once"],
  ["0003", "HTTP/JSON e WebSocket em vez de protocolo binário", "0003-http-json-e-websocket"],
  ["0004", "Chaves de API com papéis e hash em repouso", "0004-chaves-de-api-com-papeis"],
  ["0005", "Single-node primeiro; cluster fora do escopo", "0005-single-node-primeiro"],
  ["0006", "Console embutido sem etapa de build", "0006-console-embutido-sem-build"],
  ["0007", "Telemetria amostrada na leitura, sem goroutine", "0007-telemetria-amostrada-na-leitura"],
  ["0008", "Extend, nack com atraso e limite em voo por consumidor", "0008-controles-de-entrega-do-consumidor"],
  ["0009", "Um único modelo: tópico com partições e grupos, sem subjects/exchanges", "0009-um-modelo-topico-particao-grupo"],
  ["0010", "Dedupe de publish por msg_id em memória, com janela configurável", "0010-dedupe-por-msg-id-em-memoria"],
  ["0011", "Reset de grupo por timestamp, com exatamente um alvo", "0011-reset-por-timestamp"],
  ["0012", "Drain de WebSocket no shutdown e reconexão automática no SDK Go", "0012-drain-de-websocket-e-reconexao"],
  ["0013", "Disponibilidade sem cluster: trava do diretório, ativo/passivo e backup", "0013-disponibilidade-sem-cluster"],
  ["0014", "Foco: o melhor broker de um nó para times pequenos e médios", "0014-foco-em-times-pequenos-e-medios"],
];

const COMPARISON = [
  { aspect: "Protocolo", tiny: "HTTP/JSON + WebSocket", kafka: "Binário próprio", nats: "Binário próprio", rabbit: "AMQP" },
  { aspect: "Deploy", tiny: "1 binário", kafka: "Cluster + KRaft/ZooKeeper", nats: "1 binário", rabbit: "Erlang + plugins" },
  { aspect: "Modelo", tiny: "Tópicos, partições, offsets", kafka: "Tópicos, partições, offsets", nats: "Streams + subjects", rabbit: "Filas e exchanges" },
  { aspect: "Entrega", tiny: "At-least-once", kafka: "At-least-once / exactly-once", nats: "At-least-once", rabbit: "At-least-once" },
  { aspect: "Console", tiny: "Embutido no binário", kafka: "Externo", nats: "Externo", rabbit: "Externo" },
  { aspect: "Cluster", tiny: "Não (single-node)", kafka: "Sim", nats: "Sim", rabbit: "Sim" },
];

const QUICKSTART = `git clone https://github.com/olhy-services/olhy-tiny-tunnel.git
cd olhy-tiny-tunnel
make build
./bin/tinytunnel serve
# console em http://localhost:8080`;

const QUICKSTART_AUTH = `TINYTUNNEL_API_KEYS="admin-local:admin" ./bin/tinytunnel serve`;

const QUICKSTART_DOCKER = `docker compose up --build
# ou, sem compose:
docker build -t olhy-tinytunnel:dev .
docker run --rm -p 8080:8080 -v tt-data:/data olhy-tinytunnel:dev`;

// Medianas de docs/BENCHMARK.md (2026-12-20). Atualize junto com o arquivo.
const BENCH_ROWS: Array<[string, string, string, string]> = [
  ["interval", "uma a uma", "24.520", "2,4 ms"],
  ["interval", "lote de 100", "233.989", "15,6 ms"],
  ["always", "uma a uma", "5.220", "4,7 ms"],
  ["always", "lote de 100", "86.276", "87,8 ms"],
];

const LINKS = [
  { label: "README completo", href: `${REPO}#readme` },
  { label: "Referência da API", href: `${REPO}/blob/main/docs/API.md` },
  { label: "ADRs", href: `${REPO}/tree/main/docs/adr` },
  { label: "Roadmap", href: `${REPO}/blob/main/docs/ROADMAP.md` },
  { label: "Benchmark", href: `${REPO}/blob/main/docs/BENCHMARK.md` },
  { label: "SDK Node.js", href: `${REPO}/tree/main/sdk/nodejs` },
  { label: "SDK Go (pkg/client)", href: `${REPO}/tree/main/pkg/client` },
  { label: "Licença", href: `${REPO}/blob/main/LICENSE` },
];

function BrandMark() {
  return (
    <svg viewBox="0 0 24 24" width="22" height="22" fill="none" aria-hidden="true">
      <path d="M3 19V12a7 7 0 0 1 14 0v7" stroke="currentColor" strokeWidth="1.5" />
      <path d="M7 19v-6a3 3 0 0 1 6 0v6" stroke="currentColor" strokeWidth="1.5" />
      <rect x="15" y="10" width="6" height="4.5" rx="0.8" stroke="currentColor" strokeWidth="1.3" />
    </svg>
  );
}

export default function App() {
  return (
    <div className="page">
      <a className="skip-link" href="#conteudo">
        Pular para o conteúdo
      </a>

      <header className="site-header">
        <div className="container header-inner">
          <a className="brand" href="#topo" aria-label="Olhy Tiny Tunnel, início">
            <span className="brand-mark">
              <BrandMark />
            </span>
            <span className="brand-name">
              olhy<span className="brand-slash">/</span>tiny-tunnel
            </span>
          </a>
          <nav className="nav" aria-label="Seções">
            {NAV.map((item) => (
              <a key={item.href} className="nav-link" href={item.href}>
                {item.label}
              </a>
            ))}
          </nav>
          <div className="header-actions">
            <LevelMeter />
            <a className="btn btn-ghost btn-sm" href={REPO} target="_blank" rel="noreferrer">
              GitHub
            </a>
          </div>
        </div>
      </header>

      <main id="conteudo">
        <section id="topo" className="hero" data-level="SUPERFÍCIE">
          <PixelCanvas
            scene={surfaceNight}
            className="stage-bg"
            avoid=".hero-copy > *, .hero-terminal, .spec-item"
          />
          <div className="container hero-grid">
            <div className="hero-copy">
              <p className="kicker">
                <span className="kicker-num">BROKER DE MENSAGENS</span> · GO · SINGLE-NODE
              </p>
              <h1 className="hero-title">
                Mensageria séria em um
                <span className="hero-title-em"> único binário.</span>
              </h1>
              <p className="hero-lead">
                Tópicos, partições, consumer groups e console administrativo no mesmo processo.
                Protocolo JSON sobre HTTP e WebSocket, log append-only em disco e uma API que você
                entende inteira — sem JVM, sem cluster obrigatório, sem etapa de build no frontend.
              </p>
              <div className="hero-actions">
                <a className="btn btn-primary" href="#simulador">
                  Explorar o simulador
                  <ArrowRight size={16} aria-hidden="true" />
                </a>
                <a className="btn btn-ghost" href={REPO} target="_blank" rel="noreferrer">
                  Ver no GitHub
                </a>
              </div>
              <ul className="hero-facts" aria-label="Fatos técnicos">
                <li>Go 1.22+</li>
                <li>uma única dependência externa</li>
                <li>1 processo · 1 diretório de dados</li>
              </ul>
            </div>

            <div className="hero-terminal">
              <HeroTerminal />
            </div>
          </div>

          <div className="container">
            <dl className="spec-strip" aria-label="Especificações em resumo">
              {SPECS.map((spec) => (
                <div key={spec.label} className="spec-item">
                  <dt>{spec.label}</dt>
                  <dd>{spec.value}</dd>
                </div>
              ))}
            </dl>
          </div>
        </section>

        <div className="tunnels">
          <PixelCanvas scene={partitionTunnels} className="tunnels-canvas" />
        </div>

        <section id="identidade" className="section section-mascot" data-level="A TOCA">
          <PixelCanvas scene={STAGES.entrance} className="stage-bg" />
          <div className="container mascot-grid">
            <div
              className="mascot-art panel"
              role="img"
              aria-label="Tatu-bola em pixel art saindo do túnel e empurrando três mensagens até as posições 0, 1 e 2 da fila"
            >
              <PixelCanvas scene={mascotDig} className="mascot-canvas" />
            </div>
            <div className="mascot-copy">
              <p className="kicker">
                <span className="kicker-num">POR QUE TATU-BOLA</span>
              </p>
              <h2 className="mascot-title">
                Pequeno, resistente e
                <br />
                cavando o próprio túnel.
              </h2>
              <p className="mascot-text">
                O tatu-bola cabe no que existe: cava o túnel, se protege e segue. O Tiny Tunnel
                carrega o mesmo espírito — um broker que não precisa de exército para existir. Ele
                abre o caminho pelo túnel que é seu e empurra cada mensagem para fora em fila, com
                offset em cada envelope.
              </p>
              <p className="mascot-text mascot-text-muted">
                O nome não é marketing de nuvem: é engenharia de terreno. Um processo enxuto que
                resolve filas de trabalho, eventos de domínio e fan-out de webhooks sem pedir uma
                plataforma inteira em troca.
              </p>
              <div className="mascot-tags">
                <span className="mono-tag">single-node</span>
                <span className="mono-tag">binário estático</span>
                <span className="mono-tag">console embutido</span>
                <span className="mono-tag">log em segmentos</span>
              </div>
            </div>
          </div>
        </section>

        <section id="simulador" className="section section-lab" data-level="LV.01 · TOCA">
          <PixelCanvas scene={STAGES.burrow} className="stage-bg" />
          <div className="container">
            <div className="section-head">
              <p className="kicker">
                <span className="kicker-num kicker-lv">LV.01</span> · SIMULADOR
              </p>
              <h2>Veja o broker vivo, não um slide.</h2>
              <p>
                Publicação, partição, ack, dedupe e drenagem são regras reais do código rodando
                aqui em JavaScript: FNV-1a 32, assignment por módulo, janela de idempotência e
                frames do protocolo WebSocket. Mexe nos controles.
              </p>
            </div>
            <BrokerLab />
          </div>
        </section>

        <section id="arquitetura" className="section" data-level="LV.02 · CAMADAS">
          <PixelCanvas scene={STAGES.strata} className="stage-bg" />
          <div className="container">
            <div className="section-head">
              <p className="kicker">
                <span className="kicker-num kicker-lv">LV.02</span> · ARQUITETURA
              </p>
              <h2>Quatro camadas, um processo.</h2>
              <p>
                O binário embute API, broker, armazenamento e console. Cada pacote tem uma
                responsabilidade só — e o desenho inteiro cabe na tela.
              </p>
            </div>
            <ArchitectureDiagram />
            <div className="ops-grid">
              {OPS_CARDS.map((card) => (
                <article key={card.title} className="ops-card panel">
                  <div className="ops-head">
                    <span className="ops-icon" aria-hidden="true">
                      <card.icon size={16} />
                    </span>
                    <span className="ops-tag">{card.tag}</span>
                  </div>
                  <h3>{card.title}</h3>
                  <p>{card.text}</p>
                  <ul>
                    {card.points.map((point) => (
                      <li key={point}>{point}</li>
                    ))}
                  </ul>
                </article>
              ))}
            </div>
          </div>
        </section>

        <section id="api" className="section" data-level="LV.03 · ROCHA">
          <PixelCanvas scene={STAGES.bedrock} className="stage-bg" />
          <div className="container">
            <div className="section-head">
              <p className="kicker">
                <span className="kicker-num kicker-lv">LV.03</span> · PROTOCOLO
              </p>
              <h2>O contrato é JSON. A depuração é curl.</h2>
              <p>
                Sem protocolo binário proprietário no caminho: publicar, consumir, confirmar e
                resetar são rotas REST com envelope de erro único. O console usa exatamente essa
                API — não existe rótula privilegiada.
              </p>
            </div>
            <ApiExplorer />
          </div>
        </section>

        <section id="sdk" className="section" data-level="LV.04 · AQUÍFERO">
          <PixelCanvas scene={STAGES.aquifer} className="stage-bg" />
          <div className="container">
            <div className="section-head">
              <p className="kicker">
                <span className="kicker-num kicker-lv">LV.04</span> · SDKs E CLI
              </p>
              <h2>Mesmo contrato em Go, Node.js e no terminal.</h2>
              <p>
                O SDK Go e a CLI moram no mesmo módulo. O SDK Node.js não tem dependências de
                runtime e valida as respostas antes de entregar. WebSocket com reconexão e
                backoff é o padrão nos dois.
              </p>
            </div>
            <SdkTabs />
          </div>
        </section>

        <section id="decisoes" className="section" data-level="LV.05 · CRISTAIS">
          <PixelCanvas scene={STAGES.crystals} className="stage-bg" />
          <div className="container">
            <div className="section-head">
              <p className="kicker">
                <span className="kicker-num kicker-lv">LV.05</span> · DECISÕES
              </p>
              <h2>Arquitetura registrada, não herdada.</h2>
              <p>
                Toda decisão que mudou o contrato do broker virou uma ADR com contexto,
                alternativas e consequências. São 14 documentos públicos no repositório.
              </p>
            </div>
            <div className="adr-grid">
              {ADRS.map(([num, title, slug]) => (
                <a
                  key={num}
                  className="adr-card panel"
                  href={`${REPO}/blob/main/docs/adr/${slug}.md`}
                  target="_blank"
                  rel="noreferrer"
                >
                  <span className="adr-num">{num}</span>
                  <span className="adr-title">{title}</span>
                  <span className="adr-arrow" aria-hidden="true">
                    <ArrowRight size={14} />
                  </span>
                </a>
              ))}
            </div>
          </div>
        </section>

        <section id="comparativo" className="section" data-level="LV.06 · MINA">
          <PixelCanvas scene={STAGES.mine} className="stage-bg" />
          <div className="container">
            <div className="section-head">
              <p className="kicker">
                <span className="kicker-num kicker-lv">LV.06</span> · COMPARATIVO
              </p>
              <h2>Escolha a ferramenta pelo tamanho do problema.</h2>
              <p>
                O Tiny Tunnel não finge ser Kafka. Ele troca escala horizontal por simplicidade
                operacional e legibilidade. Se precisa de cluster, transação distribuída ou
                milhões por segundo, use um dos projetos da direita.
              </p>
            </div>
            <div className="compare-wrap panel">
              <table className="compare-table">
                <thead>
                  <tr>
                    <th scope="col">Aspecto</th>
                    <th scope="col" className="col-tiny">Tiny Tunnel</th>
                    <th scope="col">Kafka</th>
                    <th scope="col">NATS JetStream</th>
                    <th scope="col">RabbitMQ</th>
                  </tr>
                </thead>
                <tbody>
                  {COMPARISON.map((row) => (
                    <tr key={row.aspect}>
                      <th scope="row">{row.aspect}</th>
                      <td className="col-tiny">{row.tiny}</td>
                      <td>{row.kafka}</td>
                      <td>{row.nats}</td>
                      <td>{row.rabbit}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <div className="fit-row">
              <div className="fit-card fit-yes panel">
                <span className="fit-label">Bom para</span>
                <ul>
                  <li>jobs em background e processamento assíncrono</li>
                  <li>eventos entre serviços do mesmo produto</li>
                  <li>fan-out de webhooks e integrações</li>
                  <li>ambientes pequenos que precisam de persistência real</li>
                </ul>
              </div>
              <div className="fit-card fit-no panel">
                <span className="fit-label">Não é para</span>
                <ul>
                  <li>replicação entre data centers</li>
                  <li>transações distribuídas</li>
                  <li>milhões de mensagens por segundo</li>
                  <li>substituir Kafka/NATS/Rabbit em larga escala</li>
                </ul>
              </div>
            </div>
            <div className="bench panel">
              <div className="win-bar">
                <span className="win-title">benchmark · um nó</span>
                <span className="win-meta">tinytunnel bench</span>
              </div>
              <div className="bench-scroll">
                <table className="compare-table bench-table">
                  <thead>
                    <tr>
                      <th scope="col">fsync</th>
                      <th scope="col">Envio</th>
                      <th scope="col" className="col-tiny">msg/s</th>
                      <th scope="col">p99</th>
                    </tr>
                  </thead>
                  <tbody>
                    {BENCH_ROWS.map(([fsync, mode, rate, p99]) => (
                      <tr key={fsync + mode}>
                        <th scope="row">{fsync}</th>
                        <td>{mode}</td>
                        <td className="col-tiny">{rate}</td>
                        <td>{p99}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <p className="bench-note">
                Medido em 2026-12-20 num notebook i5-10210U com SSD NVMe, cliente e servidor na mesma
                máquina, 16 publicadores, valores de 256 B, mediana de 3 rodadas; p99 é por requisição. É um piso, não um teto: reproduza com{" "}
                <code>scripts/bench-local.sh</code> e veja o{" "}
                <a href={`${REPO}/blob/main/docs/BENCHMARK.md`} target="_blank" rel="noreferrer">
                  método e os demais cenários
                </a>
                .
              </p>
            </div>
          </div>
        </section>

        <section id="comecar" className="section section-start" data-level="LV.07 · SAÍDA">
          <PixelCanvas scene={STAGES.sunrise} className="stage-bg" />
          <div className="container">
            <div className="section-head">
              <p className="kicker">
                <span className="kicker-num kicker-lv">LV.07</span> · COMEÇAR
              </p>
              <h2>Do zero ao console em um comando.</h2>
              <p>
                Requer Go 1.22+. Sem chaves configuradas o broker sobe aberto para avaliação;
                em qualquer ambiente exposto, defina <code className="inline">TINYTUNNEL_API_KEYS</code>.
              </p>
            </div>

            <div className="start-grid">
              <div className="start-block">
                <div className="code-block panel">
                  <div className="win-bar">
                    <span className="win-title">1 · compilar e subir</span>
                    <CopyButton text={QUICKSTART} label="Copiar comandos de build local" />
                  </div>
                  <pre className="code-pre">
                    <Code source={QUICKSTART} lang="shell" />
                  </pre>
                </div>
                <div className="code-block panel">
                  <div className="win-bar">
                    <span className="win-title">2 · com autenticação desde o início</span>
                    <CopyButton text={QUICKSTART_AUTH} label="Copiar comando com autenticação" />
                  </div>
                  <pre className="code-pre">
                    <Code source={QUICKSTART_AUTH} lang="shell" />
                  </pre>
                </div>
              </div>

              <div className="start-block">
                <div className="code-block panel">
                  <div className="win-bar">
                    <span className="win-title">ou · docker</span>
                    <CopyButton text={QUICKSTART_DOCKER} label="Copiar comandos Docker" />
                  </div>
                  <pre className="code-pre">
                    <Code source={QUICKSTART_DOCKER} lang="shell" />
                  </pre>
                </div>

                <div className="links-panel panel">
                  <span className="links-title">Continue lendo</span>
                  <ul>
                    {LINKS.map((link) => (
                      <li key={link.href}>
                        <a href={link.href} target="_blank" rel="noreferrer">
                          <span>{link.label}</span>
                          <ArrowRight size={14} aria-hidden="true" />
                        </a>
                      </li>
                    ))}
                  </ul>
                </div>
              </div>
            </div>
          </div>
        </section>
      </main>

      <footer className="site-footer">
        <PixelCanvas scene={footerStroll} className="footer-stroll" frameMs={90} />
        <div className="container footer-inner">
          <div>
            <span className="brand-name footer-brand">
              olhy<span className="brand-slash">/</span>tiny-tunnel
            </span>
            <p className="footer-note">Broker de mensagens leve, single-node, escrito em Go.</p>
          </div>
          <div className="footer-links">
            <a href={REPO} target="_blank" rel="noreferrer">GitHub</a>
            <a href={`${REPO}/blob/main/docs/API.md`} target="_blank" rel="noreferrer">API</a>
            <a href={`${REPO}/tree/main/docs/adr`} target="_blank" rel="noreferrer">ADRs</a>
            <a href={`${REPO}/blob/main/LICENSE`} target="_blank" rel="noreferrer">Licença</a>
          </div>
        </div>
      </footer>
    </div>
  );
}
