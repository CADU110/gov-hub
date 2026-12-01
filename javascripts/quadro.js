/*
 * Quadro: moldura de leitura com deslocamento e zoom livres para figuras
 * grandes (estilo prancheta infinita).
 *
 * Diagramas exportados de ferramentas externas chegam com resolucao muito maior
 * que a coluna de texto do MkDocs. Encolhidos para caber, o rotulo fica
 * ilegivel; no tamanho natural, a pagina inteira ganha barras de rolagem e a
 * leitura vira um exercicio de mira. Aqui a figura vive num plano proprio: o
 * conteudo recebe `translate` + `scale` e a area que o hospeda corta o excesso,
 * entao arrastar e ampliar nunca mexem no fluxo do documento.
 *
 * Uso no Markdown (o `markdown="1"` deixa o MkDocs reescrever o caminho da
 * imagem, o que nao acontece dentro de HTML puro):
 *
 *   <figure class="quadro" markdown="1">
 *   ![texto alternativo](../assets/software/figura.png)
 *   <figcaption>...</figcaption>
 *   </figure>
 *
 * A roda do mouse so amplia com Ctrl (ou Cmd) pressionado, ou em tela cheia.
 * Sem essa regra o quadro sequestraria a rolagem da pagina toda vez que o
 * ponteiro passasse por cima dele.
 */
(function () {
  "use strict";

  var MIN = 0.05;          // 5% -- diagramas de 2300 px cabem em telas pequenas
  var MAX = 8;             // 800% -- o suficiente para ler rotulo de 6 px
  var FATOR_RODA = 1.12;   // passo por entalhe da roda
  var FATOR_BOTAO = 1.4;   // passo por clique nos botoes
  var MARGEM = 48;         // pixels do conteudo que sempre continuam visiveis
  var PASSO_TECLA = 60;

  function botao(rotulo, titulo, acao) {
    var b = document.createElement("button");
    b.type = "button";
    b.className = "quadro__botao";
    b.textContent = rotulo;
    b.title = titulo;
    b.setAttribute("aria-label", titulo);
    b.dataset.acao = acao;
    return b;
  }

  function montar(figura) {
    var alvo = figura.querySelector("img, svg, iframe");
    if (!alvo) return;

    var legenda = figura.querySelector("figcaption");
    var moldura = document.createElement("div");
    moldura.className = "quadro__moldura";

    var barra = document.createElement("div");
    barra.className = "quadro__barra";

    var ajuda = document.createElement("span");
    ajuda.className = "quadro__ajuda";
    ajuda.textContent = "Arraste para mover · Ctrl + roda para ampliar";

    var nivel = document.createElement("span");
    nivel.className = "quadro__nivel";

    var controles = document.createElement("div");
    controles.className = "quadro__controles";
    controles.appendChild(botao("−", "Reduzir", "reduzir"));
    controles.appendChild(nivel);
    controles.appendChild(botao("+", "Ampliar", "ampliar"));
    controles.appendChild(botao("⤢", "Enquadrar", "ajustar"));
    controles.appendChild(botao("1:1", "Tamanho real", "real"));
    controles.appendChild(botao("⛶", "Tela cheia", "tela"));

    barra.appendChild(ajuda);
    barra.appendChild(controles);

    var area = document.createElement("div");
    area.className = "quadro__area";
    area.tabIndex = 0;
    area.setAttribute("role", "application");
    area.setAttribute(
      "aria-label",
      "Quadro navegavel: arraste para mover, Ctrl e roda para ampliar, setas do teclado para deslocar"
    );

    var tela = document.createElement("div");
    tela.className = "quadro__tela";

    var dica = document.createElement("div");
    dica.className = "quadro__dica";
    dica.textContent = "Use Ctrl + roda para ampliar";
    dica.setAttribute("aria-hidden", "true");

    // A figura original vira apenas a casca: a moldura entra no lugar do alvo e
    // a legenda continua fora dela, para nao rolar junto com o desenho.
    // O md_in_html embrulha a imagem num paragrafo; ele fica vazio depois da
    // mudanca e abriria um vao entre a moldura e a legenda.
    var recipiente = alvo.parentNode;
    figura.insertBefore(moldura, figura.firstChild);
    tela.appendChild(alvo);
    if (recipiente !== figura && !recipiente.textContent.trim() && !recipiente.children.length) {
      recipiente.remove();
    }
    area.appendChild(tela);
    area.appendChild(dica);
    moldura.appendChild(barra);
    moldura.appendChild(area);
    if (legenda) figura.appendChild(legenda);

    var escala = 1;
    var x = 0;
    var y = 0;
    var natural = { largura: 0, altura: 0 };

    function medir() {
      if (alvo.naturalWidth) {
        natural.largura = alvo.naturalWidth;
        natural.altura = alvo.naturalHeight;
        return;
      }
      // SVG embutido e iframe nao expoem tamanho natural: vale o viewBox ou os
      // atributos declarados, com a caixa renderizada como ultimo recurso.
      var caixa = alvo.getBoundingClientRect();
      var vb = alvo.viewBox && alvo.viewBox.baseVal;
      natural.largura = (vb && vb.width) || parseFloat(alvo.getAttribute("width")) || caixa.width || 800;
      natural.altura = (vb && vb.height) || parseFloat(alvo.getAttribute("height")) || caixa.height || 600;
    }

    function aplicar() {
      tela.style.width = natural.largura + "px";
      tela.style.height = natural.altura + "px";
      tela.style.transform = "translate(" + x + "px, " + y + "px) scale(" + escala + ")";
      nivel.textContent = Math.round(escala * 100) + "%";
    }

    // Sem limite, um arrasto distraido joga o desenho para fora da area e nao
    // ha rolagem que o traga de volta: mantem-se sempre uma faixa visivel.
    function limitar() {
      var largura = area.clientWidth;
      var altura = area.clientHeight;
      var l = natural.largura * escala;
      var a = natural.altura * escala;
      x = Math.min(largura - Math.min(MARGEM, l), Math.max(Math.min(MARGEM, l) - l, x));
      y = Math.min(altura - Math.min(MARGEM, a), Math.max(Math.min(MARGEM, a) - a, y));
    }

    function ajustar() {
      medir();
      var largura = area.clientWidth;
      var altura = area.clientHeight;
      if (!natural.largura || !natural.altura || !largura || !altura) return;
      escala = Math.min(MAX, Math.max(MIN, Math.min(largura / natural.largura, altura / natural.altura)));
      x = (largura - natural.largura * escala) / 2;
      y = (altura - natural.altura * escala) / 2;
      aplicar();
    }

    // Amplia mantendo fixo o ponto sob o ponteiro -- e o que faz o zoom parecer
    // continuo em vez de saltar para o centro a cada passo.
    function ampliarEm(fator, clienteX, clienteY) {
      var caixa = area.getBoundingClientRect();
      var px = clienteX === undefined ? caixa.width / 2 : clienteX - caixa.left;
      var py = clienteY === undefined ? caixa.height / 2 : clienteY - caixa.top;
      var nova = Math.min(MAX, Math.max(MIN, escala * fator));
      if (nova === escala) return;
      x = px - ((px - x) / escala) * nova;
      y = py - ((py - y) / escala) * nova;
      escala = nova;
      limitar();
      aplicar();
    }

    function tamanhoReal() {
      var caixa = area.getBoundingClientRect();
      ampliarEm(1 / escala, caixa.left + caixa.width / 2, caixa.top + caixa.height / 2);
    }

    function deslocar(dx, dy) {
      x += dx;
      y += dy;
      limitar();
      aplicar();
    }

    var temporizadorDica;
    function mostrarDica() {
      dica.classList.add("quadro__dica--visivel");
      clearTimeout(temporizadorDica);
      temporizadorDica = setTimeout(function () {
        dica.classList.remove("quadro__dica--visivel");
      }, 1400);
    }

    controles.addEventListener("click", function (evento) {
      var alvoBotao = evento.target.closest(".quadro__botao");
      if (!alvoBotao) return;
      var acao = alvoBotao.dataset.acao;
      if (acao === "ampliar") ampliarEm(FATOR_BOTAO);
      else if (acao === "reduzir") ampliarEm(1 / FATOR_BOTAO);
      else if (acao === "ajustar") ajustar();
      else if (acao === "real") tamanhoReal();
      else if (acao === "tela") {
        if (document.fullscreenElement === moldura) document.exitFullscreen();
        else if (moldura.requestFullscreen) moldura.requestFullscreen();
      }
    });

    area.addEventListener(
      "wheel",
      function (evento) {
        var cheia = document.fullscreenElement === moldura;
        if (!evento.ctrlKey && !evento.metaKey && !cheia) {
          mostrarDica();
          return; // a pagina rola normalmente
        }
        evento.preventDefault();
        var fator = evento.deltaY < 0 ? FATOR_RODA : 1 / FATOR_RODA;
        ampliarEm(fator, evento.clientX, evento.clientY);
      },
      { passive: false }
    );

    // --- arrasto e pinca -----------------------------------------------------
    var ponteiros = new Map();
    var distanciaInicial = 0;
    var escalaInicial = 1;

    area.addEventListener("pointerdown", function (evento) {
      if (evento.button !== 0 && evento.pointerType === "mouse") return;
      ponteiros.set(evento.pointerId, { x: evento.clientX, y: evento.clientY });
      area.setPointerCapture(evento.pointerId);
      area.classList.add("quadro__area--arrastando");
      if (ponteiros.size === 2) {
        var p = Array.from(ponteiros.values());
        distanciaInicial = Math.hypot(p[0].x - p[1].x, p[0].y - p[1].y);
        escalaInicial = escala;
      }
    });

    area.addEventListener("pointermove", function (evento) {
      var anterior = ponteiros.get(evento.pointerId);
      if (!anterior) return;
      var atual = { x: evento.clientX, y: evento.clientY };
      ponteiros.set(evento.pointerId, atual);

      if (ponteiros.size >= 2) {
        var p = Array.from(ponteiros.values());
        var distancia = Math.hypot(p[0].x - p[1].x, p[0].y - p[1].y);
        if (distanciaInicial > 0) {
          evento.preventDefault();
          var alvoEscala = Math.min(MAX, Math.max(MIN, escalaInicial * (distancia / distanciaInicial)));
          ampliarEm(alvoEscala / escala, (p[0].x + p[1].x) / 2, (p[0].y + p[1].y) / 2);
        }
        return;
      }
      evento.preventDefault();
      deslocar(atual.x - anterior.x, atual.y - anterior.y);
    });

    function soltar(evento) {
      ponteiros.delete(evento.pointerId);
      if (ponteiros.size < 2) distanciaInicial = 0;
      if (!ponteiros.size) area.classList.remove("quadro__area--arrastando");
    }
    area.addEventListener("pointerup", soltar);
    area.addEventListener("pointercancel", soltar);
    area.addEventListener("pointerleave", soltar);

    area.addEventListener("dblclick", function (evento) {
      ampliarEm(FATOR_BOTAO, evento.clientX, evento.clientY);
    });

    area.addEventListener("keydown", function (evento) {
      var teclas = {
        ArrowLeft: [PASSO_TECLA, 0],
        ArrowRight: [-PASSO_TECLA, 0],
        ArrowUp: [0, PASSO_TECLA],
        ArrowDown: [0, -PASSO_TECLA]
      };
      if (teclas[evento.key]) {
        evento.preventDefault();
        deslocar(teclas[evento.key][0], teclas[evento.key][1]);
      } else if (evento.key === "+" || evento.key === "=") {
        evento.preventDefault();
        ampliarEm(FATOR_BOTAO);
      } else if (evento.key === "-" || evento.key === "_") {
        evento.preventDefault();
        ampliarEm(1 / FATOR_BOTAO);
      } else if (evento.key === "0") {
        evento.preventDefault();
        ajustar();
      }
    });

    // O tamanho util muda ao entrar e sair da tela cheia; reenquadrar evita que
    // o desenho fique num canto da tela grande.
    document.addEventListener("fullscreenchange", function () {
      var cheia = document.fullscreenElement === moldura;
      moldura.classList.toggle("quadro__moldura--cheia", cheia);
      setTimeout(ajustar, 60);
    });

    if (alvo.complete === false) alvo.addEventListener("load", ajustar, { once: true });
    ajustar();

    if (window.ResizeObserver) {
      var pendente;
      new ResizeObserver(function () {
        clearTimeout(pendente);
        pendente = setTimeout(ajustar, 120);
      }).observe(area);
    }
  }

  function iniciar() {
    document.querySelectorAll("figure.quadro, .quadro[data-quadro]").forEach(function (figura) {
      if (figura.dataset.quadroPronto) return;
      figura.dataset.quadroPronto = "1";
      montar(figura);
    });
  }

  if (typeof document$ !== "undefined") document$.subscribe(iniciar);
  else document.addEventListener("DOMContentLoaded", iniciar);
})();
