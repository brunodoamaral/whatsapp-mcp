package main

import (
	"strings"
	"testing"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

var (
	testKey  = []byte("SECRET-MEDIA-KEY-0123456789abcdef")
	testHash = []byte("sha256-of-the-plaintext")
)

func testImage() *waE2E.ImageMessage {
	return &waE2E.ImageMessage{
		URL:           proto.String("https://mmg.whatsapp.net/v/t62/abc.enc"),
		MediaKey:      testKey,
		FileSHA256:    testHash,
		FileEncSHA256: []byte("enc"),
		FileLength:    proto.Uint64(1234),
		JPEGThumbnail: []byte("thumb"),
	}
}

// spaCard is shaped like the "DIA DE SPA" catalog card that was dropped on
// 2026-12-14.
func spaCard() *waE2E.ProductMessage {
	return &waE2E.ProductMessage{
		Product: &waE2E.ProductMessage_ProductSnapshot{
			ProductImage:    testImage(),
			ProductID:       proto.String("2477"),
			Title:           proto.String("DIA DE SPA"),
			Description:     proto.String("Precio: $120.000 (de lunes a viernes)\nFines de semana: $150.000"),
			CurrencyCode:    proto.String("ARS"),
			PriceAmount1000: proto.Int64(120_000_000),
		},
		BusinessOwnerJID: proto.String("243069714706489@lid"),
	}
}

func mustContain(t *testing.T, got string, wants ...string) {
	t.Helper()
	for _, w := range wants {
		if !strings.Contains(got, w) {
			t.Errorf("content %q lacks %q", got, w)
		}
	}
}

func TestExtractProduct(t *testing.T) {
	e := extractMessage(&waE2E.Message{ProductMessage: spaCard()})
	if e.Kind != "product" || !e.Rich || e.storedKind() != "product" {
		t.Fatalf("kind=%q rich=%v", e.Kind, e.Rich)
	}
	mustContain(t, e.Content, "[Produto] DIA DE SPA", "Preço: ARS 120000", "Fines de semana: $150.000")
	if e.Media == nil || e.Media.Type != "image" || string(e.Media.Key) != string(testKey) || e.Media.Length != 1234 {
		t.Fatalf("media = %+v", e.Media)
	}
}

func TestExtractProductSalePriceAndCatalogImageFallback(t *testing.T) {
	pm := &waE2E.ProductMessage{
		Product: &waE2E.ProductMessage_ProductSnapshot{
			Title: proto.String("Bolo"), CurrencyCode: proto.String("BRL"),
			PriceAmount1000: proto.Int64(99_900), SalePriceAmount1000: proto.Int64(79_500),
		},
		Catalog: &waE2E.ProductMessage_CatalogSnapshot{CatalogImage: testImage(), Title: proto.String("Doces")},
	}
	e := extractMessage(&waE2E.Message{ProductMessage: pm})
	mustContain(t, e.Content, "Preço: BRL 79.50 (de BRL 99.90)", "[Catálogo] Doces")
	if e.Media == nil {
		t.Fatal("expected the catalog image as media")
	}
}

func TestExtractUnwrapsEphemeral(t *testing.T) {
	m := &waE2E.Message{EphemeralMessage: &waE2E.FutureProofMessage{
		Message: &waE2E.Message{ProductMessage: spaCard()},
	}}
	if e := extractMessage(m); e.Kind != "product" {
		t.Fatalf("kind = %q", e.Kind)
	}
}

func TestExtractImageCaption(t *testing.T) {
	img := testImage()
	img.Caption = proto.String("olha isso")
	e := extractMessage(&waE2E.Message{ImageMessage: img})
	if e.Kind != "image" || e.Content != "olha isso" || e.Media == nil || e.Rich || e.storedKind() != "" {
		t.Fatalf("got %+v", e)
	}
}

func TestExtractInteractiveCarousel(t *testing.T) {
	card := func(title, body string) *waE2E.InteractiveMessage {
		return &waE2E.InteractiveMessage{
			Header: &waE2E.InteractiveMessage_Header{
				Title: proto.String(title),
				Media: &waE2E.InteractiveMessage_Header_ImageMessage{ImageMessage: testImage()},
			},
			Body: &waE2E.InteractiveMessage_Body{Text: proto.String(body)},
			InteractiveMessage: &waE2E.InteractiveMessage_NativeFlowMessage_{NativeFlowMessage: &waE2E.InteractiveMessage_NativeFlowMessage{
				Buttons: []*waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{{
					Name:             proto.String("cta_url"),
					ButtonParamsJSON: proto.String(`{"display_text":"Ver","url":"https://example.com/spa"}`),
				}},
			}},
		}
	}
	m := &waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{
		Body: &waE2E.InteractiveMessage_Body{Text: proto.String("Nossos pacotes")},
		InteractiveMessage: &waE2E.InteractiveMessage_CarouselMessage_{CarouselMessage: &waE2E.InteractiveMessage_CarouselMessage{
			Cards: []*waE2E.InteractiveMessage{card("Spa", "Dia inteiro"), card("Massagem", "60 min")},
		}},
	}}
	e := extractMessage(m)
	if e.Kind != "interactive" || e.Media == nil {
		t.Fatalf("got %+v", e)
	}
	mustContain(t, e.Content, "Nossos pacotes", "— 1 —\nSpa", "Dia inteiro", "— 2 —\nMassagem",
		"[Botões: Ver (https://example.com/spa)]")
}

func TestExtractTemplateWithImageHeader(t *testing.T) {
	m := &waE2E.Message{TemplateMessage: &waE2E.TemplateMessage{
		HydratedTemplate: &waE2E.TemplateMessage_HydratedFourRowTemplate{
			Title:               &waE2E.TemplateMessage_HydratedFourRowTemplate_ImageMessage{ImageMessage: testImage()},
			HydratedContentText: proto.String("Sua reserva está confirmada"),
			HydratedFooterText:  proto.String("Hotel"),
			HydratedButtons: []*waE2E.HydratedTemplateButton{
				{HydratedButton: &waE2E.HydratedTemplateButton_QuickReplyButton{QuickReplyButton: &waE2E.HydratedTemplateButton_HydratedQuickReplyButton{DisplayText: proto.String("OK")}}},
				{HydratedButton: &waE2E.HydratedTemplateButton_CallButton{CallButton: &waE2E.HydratedTemplateButton_HydratedCallButton{DisplayText: proto.String("Ligar"), PhoneNumber: proto.String("+54 2901 446809")}}},
			},
		},
	}}
	e := extractMessage(m)
	if e.Kind != "template" || e.Media == nil {
		t.Fatalf("got %+v", e)
	}
	mustContain(t, e.Content, "Sua reserva está confirmada", "Hotel", "[Botões: OK | Ligar (+54 2901 446809)]")
}

func TestExtractButtonsAndList(t *testing.T) {
	b := extractMessage(&waE2E.Message{ButtonsMessage: &waE2E.ButtonsMessage{
		Header:      &waE2E.ButtonsMessage_Text{Text: "Olá"},
		ContentText: proto.String("Escolha uma opção"),
		Buttons: []*waE2E.ButtonsMessage_Button{
			{ButtonText: &waE2E.ButtonsMessage_Button_ButtonText{DisplayText: proto.String("Sim")}},
			{ButtonText: &waE2E.ButtonsMessage_Button_ButtonText{DisplayText: proto.String("Não")}},
		},
	}})
	if b.Kind != "buttons" {
		t.Fatalf("kind = %q", b.Kind)
	}
	mustContain(t, b.Content, "Olá", "Escolha uma opção", "[Botões: Sim | Não]")

	l := extractMessage(&waE2E.Message{ListMessage: &waE2E.ListMessage{
		Title:      proto.String("Cardápio"),
		ButtonText: proto.String("Ver opções"),
		Sections: []*waE2E.ListMessage_Section{{
			Title: proto.String("Pizzas"),
			Rows:  []*waE2E.ListMessage_Row{{Title: proto.String("Margherita"), Description: proto.String("R$ 50")}},
		}},
	}})
	if l.Kind != "list" {
		t.Fatalf("kind = %q", l.Kind)
	}
	mustContain(t, l.Content, "Cardápio", "Pizzas", "• Margherita — R$ 50", "[Botões: Ver opções]")
}

func TestExtractOtherKinds(t *testing.T) {
	cases := []struct {
		name  string
		m     *waE2E.Message
		kind  string
		wants []string
	}{
		{"location", &waE2E.Message{LocationMessage: &waE2E.LocationMessage{
			DegreesLatitude: proto.Float64(-54.8), DegreesLongitude: proto.Float64(-68.3), Name: proto.String("Hotel"),
		}}, "location", []string{"[Localização] Hotel", "-54.800000,-68.300000"}},
		{"contact", &waE2E.Message{ContactMessage: &waE2E.ContactMessage{
			DisplayName: proto.String("Ana"),
			Vcard:       proto.String("BEGIN:VCARD\nFN:Ana\nitem1.TEL;waid=5521999999999:+55 21 99999-9999\nEND:VCARD"),
		}}, "contact", []string{"[Contato] Ana: +55 21 99999-9999"}},
		{"poll", &waE2E.Message{PollCreationMessageV3: &waE2E.PollCreationMessage{
			Name:    proto.String("Pizza?"),
			Options: []*waE2E.PollCreationMessage_Option{{OptionName: proto.String("Sim")}, {OptionName: proto.String("Não")}},
		}}, "poll", []string{"[Enquete] Pizza?", "• Sim", "• Não"}},
		{"order", &waE2E.Message{OrderMessage: &waE2E.OrderMessage{
			OrderTitle: proto.String("Pedido #1"), ItemCount: proto.Int32(2),
			TotalAmount1000: proto.Int64(150_000), TotalCurrencyCode: proto.String("BRL"),
		}}, "order", []string{"[Pedido] Pedido #1", "Itens: 2", "Total: BRL 150"}},
		{"reply", &waE2E.Message{TemplateButtonReplyMessage: &waE2E.TemplateButtonReplyMessage{
			SelectedDisplayText: proto.String("Ver"),
		}}, "reply", []string{"Ver"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := extractMessage(c.m)
			if e.Kind != c.kind || !e.Rich {
				t.Fatalf("got %+v", e)
			}
			mustContain(t, e.Content, c.wants...)
		})
	}
}

func TestExtractUnknownAndIgnored(t *testing.T) {
	// A type no extractor knows is reported by its field name.
	e := extractMessage(&waE2E.Message{
		MessageContextInfo:    &waE2E.MessageContextInfo{},
		RequestPaymentMessage: &waE2E.RequestPaymentMessage{},
	})
	if e.stored() || e.Kind != "unknown:requestPaymentMessage" || !e.Rich {
		t.Fatalf("got %+v", e)
	}
	// A known type with nothing in it is unknown too, not an empty row.
	if e := extractMessage(&waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{}}); e.stored() || e.Kind != "unknown:interactive" {
		t.Fatalf("got %+v", e)
	}
	// Reactions and other metadata are neither stored nor unhandled.
	if e := extractMessage(&waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{Text: proto.String("👍")}}); e.Kind != "" || e.stored() {
		t.Fatalf("got %+v", e)
	}
}

func TestRichJSONHasNoBytes(t *testing.T) {
	m := &waE2E.Message{ProductMessage: spaCard()}
	js := richJSON(m)
	if !strings.Contains(js, "DIA DE SPA") {
		t.Fatalf("raw json lost the title: %s", js)
	}
	for _, field := range []string{"mediaKey", "jpegThumbnail", "fileSha256", "fileEncSha256"} {
		if strings.Contains(js, field) {
			t.Errorf("raw json still has %s: %s", field, js)
		}
	}
	// The stored row needs the key: sanitizing must work on a copy.
	if string(m.GetProductMessage().GetProduct().GetProductImage().GetMediaKey()) != string(testKey) {
		t.Fatal("richJSON modified the original message")
	}
}

func TestQuotedMessageIDFromAnySubmessage(t *testing.T) {
	img := testImage()
	img.ContextInfo = &waE2E.ContextInfo{StanzaID: proto.String("ABC"), QuotedMessage: &waE2E.Message{Conversation: proto.String("oi")}}
	if id := quotedMessageID(&waE2E.Message{ImageMessage: img}); id != "ABC" {
		t.Fatalf("id = %q", id)
	}
	if id := quotedMessageID(&waE2E.Message{Conversation: proto.String("oi")}); id != "" {
		t.Fatalf("id = %q", id)
	}
}
