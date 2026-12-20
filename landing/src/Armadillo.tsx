type Props = {
  className?: string;
};

/**
 * Tatu-bola saindo do túnel empurrando a fila de envelopes.
 * A metáfora é a do projeto: um animal pequeno e resistente que cava o próprio
 * caminho e empurra as mensagens para fora, em fila, com offset em cada uma.
 */
export default function Armadillo({ className }: Props) {
  return (
    <svg
      className={className}
      viewBox="0 0 480 220"
      width="480"
      height="220"
      role="img"
      aria-label="Tatu-bola saindo de um túnel empurrando três envelopes numerados de 0 a 2, representando a fila de mensagens"
      xmlns="http://www.w3.org/2000/svg"
    >
      {/* chão */}
      <line className="ad-line" x1="16" y1="182" x2="464" y2="182" />
      <line className="ad-line-faint" x1="16" y1="190" x2="464" y2="190" />

      {/* túnel */}
      <path className="ad-fill-soft" d="M24 182 L24 128 C24 78 58 48 104 48 C150 48 184 78 184 128 L184 182 Z" />
      <path className="ad-line-strong" d="M24 182 L24 128 C24 78 58 48 104 48 C150 48 184 78 184 128 L184 182" />
      <path className="ad-line" d="M40 182 L40 130 C40 88 66 64 104 64 C142 64 168 88 168 130 L168 182" />
      <path className="ad-fill" d="M54 182 L54 132 C54 98 76 78 104 78 C132 78 154 98 154 132 L154 182 Z" />
      <path className="ad-line" d="M54 182 L54 132 C54 98 76 78 104 78 C132 78 154 98 154 132 L154 182" />
      {/* marcas do túnel */}
      <path className="ad-line-faint" d="M60 103 L76 97 M132 96 L148 103 M47 140 L60 136 M148 141 L161 145" />
      <path className="ad-line-faint" d="M74 58 L79 72 M110 50 L112 66 M140 60 L134 74" />

      {/* tatu-bola */}
      <g className="ad-armadillo">
        {/* cauda */}
        <path className="ad-line-strong" d="M160 158 C146 164 134 162 126 154" />
        {/* corpo/casco */}
        <path
          className="ad-fill-soft"
          d="M152 166 C144 146 150 124 172 114 C196 104 226 108 240 126 C252 142 250 160 238 168 L152 168 Z"
        />
        <path
          className="ad-line-strong"
          d="M152 166 C144 146 150 124 172 114 C196 104 226 108 240 126 C252 142 250 160 238 168"
        />
        {/* placas do casco */}
        <path className="ad-line" d="M168 120 C164 136 162 152 166 166" />
        <path className="ad-line" d="M184 113 C179 132 177 150 182 166" />
        <path className="ad-line" d="M200 111 C197 130 196 150 200 166" />
        <path className="ad-line" d="M216 114 C214 132 214 150 218 166" />
        <path className="ad-line" d="M231 121 C231 136 230 152 233 165" />
        <path className="ad-line" d="M156 140 L242 136" />
        <path className="ad-line" d="M155 153 L238 152" />
        {/* cabeça */}
        <path
          className="ad-fill-soft"
          d="M238 138 C248 132 260 134 266 142 C272 150 270 162 262 168 L238 168 Z"
        />
        <path className="ad-line-strong" d="M238 138 C248 132 260 134 266 142 C272 150 270 162 262 168" />
        {/* orelha */}
        <path className="ad-line-strong" d="M246 138 L250 127 L257 138" />
        {/* olho */}
        <circle className="ad-eye" cx="257" cy="148" r="2" />
        {/* focinho */}
        <path className="ad-line-strong" d="M266 156 L273 158 L266 161" />
        {/* patas */}
        <path className="ad-line-strong" d="M244 168 L244 180 L256 180" />
        <path className="ad-line-strong" d="M252 180 L260 180" />
        <path className="ad-line-strong" d="M174 168 L172 180 L184 180" />
        <path className="ad-line-strong" d="M190 170 L192 180 L202 180" />
      </g>

      {/* marcas de movimento */}
      <path className="ad-line-faint" d="M277 172 L287 172 M279 178 L285 178" />

      {/* envelopes empurrados */}
      <g className="ad-envelope ad-env-1">
        <rect className="ad-env-fill" x="292" y="134" width="46" height="32" rx="3" />
        <rect className="ad-accent" x="292" y="134" width="46" height="32" rx="3" />
        <path className="ad-accent" d="M293 136 L315 152 L337 136" />
        <path className="ad-accent" d="M293 165 L306 151 M337 165 L324 151" />
      </g>
      <g className="ad-envelope ad-env-2">
        <rect className="ad-env-fill" x="348" y="134" width="46" height="32" rx="3" />
        <rect className="ad-line-strong" x="348" y="134" width="46" height="32" rx="3" />
        <path className="ad-line-strong" d="M349 136 L371 152 L393 136" />
        <path className="ad-line" d="M349 165 L362 151 M393 165 L380 151" />
      </g>
      <g className="ad-envelope ad-env-3">
        <rect className="ad-env-fill" x="404" y="134" width="46" height="32" rx="3" />
        <rect className="ad-line" x="404" y="134" width="46" height="32" rx="3" />
        <path className="ad-line" d="M405 136 L427 152 L449 136" />
        <path className="ad-line-faint" d="M405 165 L418 151 M449 165 L436 151" />
      </g>

      {/* offsets */}
      <text className="ad-text ad-text-accent" x="308" y="199">0</text>
      <text className="ad-text" x="364" y="199">1</text>
      <text className="ad-text" x="420" y="199">2</text>
      <text className="ad-text" x="292" y="122">fila de mensagens</text>
      <path className="ad-line-faint" d="M390 116 L456 116 M450 112 L456 116 L450 120" />
    </svg>
  );
}
