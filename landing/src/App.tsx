import { ArrowRight } from "lucide-react";
import ApiExplorer from "./ApiExplorer";
import ArchitectureDiagram from "./ArchitectureDiagram";
import BrokerLab from "./BrokerLab";
import CopyButton from "./CopyButton";
import HeroTerminal from "./HeroTerminal";
import SdkTabs from "./SdkTabs";
import Code from "./ui/Code";
import PixelCanvas from "./pixel/PixelCanvas";
import { footerStroll, partitionTunnels } from "./pixel/scenes";
import Logo from "./ui/Logo";
import "./App.css";

const REPO = "https://github.com/olhy-services/olhy-tiny-tunnel";

const NAV = [
  { href: "#simulador", label: "Simulador" },
  { href: "#arquitetura", label: "Arquitetura" },
  { href: "#api", label: "API" },
  { href: "#sdk", label: "SDKs" },
  { href: "#comparativo", label: "Comparativo" },
];

const OPS_CARDS = [
  {
    title: "Persistência previsível",
    text: "Cada partição é um log append-only em segmentos com índice esparso, CRC32-C por registro e recuperação de cauda parcialmente escrita. Retenção por tempo e/ou tamanho remove segmentos antigos sem parar a escrita.",
    points: ["fsync always, interval (padrão 100 ms) ou never", "purge e retenção por partição", "offsets continuam avançando após purge"],
  },
  {
    title: "Operação sem surpresa",
    text: "Telemetria curta amostrada na leitura, sem goroutine de fundo, mais /metrics no formato Prometheus e /healthz público que vira 503 durante o shutdown.",
    points: ["taxas de publicação/consumo/HTTP e latência p95", "histograma de latência e gauges de WebSocket", "drenagem de WebSocket com evento draining"],
  },
  {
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
const BENCH_ROWS = [
  { name: "Lotes de 100, disco a cada 100 ms", rate: 233_989, p99: "15,6 ms" },
  { name: "Lotes de 100, disco sempre", rate: 86_276, p99: "87,8 ms" },
  { name: "Uma a uma, disco a cada 100 ms", rate: 24_520, p99: "2,4 ms" },
  { name: "Uma a uma, disco sempre", rate: 5_220, p99: "4,7 ms" },
] as const;
const BENCH_MAX = 233_989;
const count = new Intl.NumberFormat("pt-BR");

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

export default function App() {
  return (
    <div className="page">
      <a className="skip-link" href="#conteudo">
        Pular para o conteúdo
      </a>

      <header className="site-header">
        <div className="container header-inner">
          <div className="brand">
            <a href="https://company.olhy.com.br" aria-label="Olhy, página da empresa">
              <Logo />
            </a>
            <a href="#topo">Tiny Tunnel</a>
          </div>
          <nav className="nav" aria-label="Seções">
            {NAV.map((item) => (
              <a key={item.href} className="nav-link" href={item.href}>
                {item.label}
              </a>
            ))}
          </nav>
          <div className="header-actions">
            <a className="btn btn-light" href={REPO} target="_blank" rel="noreferrer">
              GitHub
            </a>
          </div>
        </div>
      </header>

      <main id="conteudo">
        <section id="topo" className="hero">
          <div className="container hero-grid">
            <h1>Um túnel. Um binário. Sua fila anda.</h1>
            <div>
              <p className="hero-lead">
                Um sistema põe a mensagem na entrada, outro pega na saída. O Tiny Tunnel guarda tudo em
                disco no caminho. É um broker de mensagens de código aberto, feito em Go, que cabe num
                servidor pequeno.
              </p>
              <div className="hero-actions">
                <a className="btn btn-primary" href="#comecar">
                  Instalar
                </a>
                <a className="btn btn-ghost" href="#simulador">
                  Brincar no simulador
                </a>
              </div>
            </div>
          </div>
          <PixelCanvas scene={partitionTunnels} rows={50} className="tunnels-canvas" />
        </section>

        <section id="tatu" className="section earth-clay">
          <div className="container tatu-grid">
            <div>
              <h2>O tatu-bola não precisa de um exército.</h2>
              <p className="lead">
                Kafka resolve problema gigante e pede um time para cuidar. Muita empresa só precisa que
                o pedido vire nota, que a nota vire e-mail e que nada se perca se a luz cair. Para isso,
                um bicho pequeno que cava o próprio túnel basta.
              </p>
            </div>
            <HeroTerminal />
          </div>
        </section>

        <section id="simulador" className="section earth-deep">
          <div className="container">
            <div className="section-head">
              <h2>Mexa no túnel.</h2>
              <p>As regras são as mesmas do código em Go, rodando aqui em JavaScript. Publique, derrube um consumidor, repita uma mensagem e veja o que acontece.</p>
            </div>
            <BrokerLab />
          </div>
        </section>

        <section id="arquitetura" className="section earth-sand">
          <div className="container">
            <div className="section-head">
              <h2>Quatro camadas. Um processo.</h2>
              <p>API, fila, disco e console sobem juntos. Não há segunda peça para instalar.</p>
            </div>
            <ArchitectureDiagram />
            <div className="ops-grid">
              {OPS_CARDS.map((card) => (
                <article key={card.title} className="ops-card panel">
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

        <section id="api" className="section earth-deep">
          <div className="container">
            <div className="section-head">
              <h2>Se você sabe usar curl, já sabe usar.</h2>
              <p>Publicar, consumir e confirmar são rotas HTTP com JSON. O console usa a mesma API que você.</p>
            </div>
            <ApiExplorer />
          </div>
        </section>

        <section id="sdk" className="section earth-clay">
          <div className="container">
            <div className="section-head">
              <h2>Go, Node.js ou terminal.</h2>
              <p>A conexão cai? Os dois SDKs reconectam sozinhos. O de Node.js não traz nenhuma outra dependência.</p>
            </div>
            <SdkTabs />
          </div>
        </section>

        <section id="comparativo" className="section earth-gold">
          <div className="container">
            <div className="section-head">
              <h2>Do tamanho do seu problema.</h2>
              <p>O Tiny Tunnel não finge ser Kafka. Se você precisa de cluster ou de milhões de mensagens por segundo, use um dos vizinhos de tabela.</p>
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
            <div className="bench">
              <h3>Quantas mensagens por segundo, num notebook comum</h3>
              <ol className="bench-list">
                {BENCH_ROWS.map((row) => (
                  <li key={row.name}>
                    <span className="bench-name">{row.name}</span>
                    <span className="bench-track">
                      <span style={{ width: `${(row.rate / BENCH_MAX) * 100}%` }} />
                    </span>
                    <span className="bench-rate">{count.format(row.rate)}</span>
                    <span className="bench-p99">p99 {row.p99}</span>
                  </li>
                ))}
              </ol>
              <p className="bench-note">
                Medido em 2026-12-20 num notebook i5-10210U com SSD NVMe, cliente e servidor na mesma
                máquina, 16 publicadores, valores de 256 B, mediana de 3 rodadas; p99 é por requisição. “Disco” é o fsync: <code>interval</code> ou <code>always</code>. Reproduza com{" "}
                <code>scripts/bench-local.sh</code> e veja o{" "}
                <a href={`${REPO}/blob/main/docs/BENCHMARK.md`} target="_blank" rel="noreferrer">
                  método e os demais cenários
                </a>
                .
              </p>
            </div>
          </div>
        </section>

        <section id="decisoes" className="section earth-sand">
          <div className="container">
            <div className="section-head">
              <h2>Todo porquê está escrito.</h2>
              <p>São 14 decisões públicas, cada uma com o contexto, as alternativas e o preço que se paga.</p>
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

        <section id="comecar" className="section earth-sky">
          <div className="container">
            <div className="section-head">
              <h2>Pode cavar.</h2>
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
        <PixelCanvas scene={footerStroll} rows={12} className="footer-stroll" frameMs={90} />
        <div className="container footer-inner">
          <Logo className="footer-logo" />
          <p>
            Código aberto da Olhy. Conheça também o <a href="https://gateway.olhy.com.br">Olhy Gateway</a> e os{" "}
            <a href="https://company.olhy.com.br">outros produtos</a>.
          </p>
          <div className="footer-links">
            <a href={REPO} target="_blank" rel="noreferrer">GitHub</a>
            <a href={`${REPO}/blob/main/docs/API.md`} target="_blank" rel="noreferrer">API</a>
            <a href={`${REPO}/blob/main/LICENSE`} target="_blank" rel="noreferrer">Licença</a>
          </div>
        </div>
      </footer>
    </div>
  );
}
