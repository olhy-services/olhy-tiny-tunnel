import { Check, Copy } from "lucide-react";
import { useState } from "react";

type Props = {
  text: string;
  label: string;
  className?: string;
};

export default function CopyButton({ text, label, className }: Props) {
  const [copied, setCopied] = useState(false);

  async function onCopy() {
    try {
      await navigator.clipboard.writeText(text);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1600);
    } catch {
      // Sem HTTPS ou sem permissão de clipboard: o código continua visível para copiar à mão.
    }
  }

  return (
    <button
      type="button"
      className={`copy-btn ${className ?? ""}`}
      onClick={onCopy}
      aria-label={label}
      title={label}
    >
      {copied ? <Check size={13} aria-hidden="true" /> : <Copy size={13} aria-hidden="true" />}
      <span>{copied ? "Copiado" : "Copiar"}</span>
    </button>
  );
}
