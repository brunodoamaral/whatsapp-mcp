package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// extracted is what the bridge keeps of one WhatsApp message: readable text
// for messages.content (and so for search and WS consumers) plus at most one
// downloadable attachment.
type extracted struct {
	// Kind names the message type. The basic kinds (text, image, video,
	// audio, document, sticker) are not stored in messages.kind: media_type
	// already says what they are.
	Kind    string
	Content string
	Media   *mediaRef
	// Rich marks a business/structured type whose sanitized proto is kept in
	// messages.raw_json, so a renderer fixed later can be checked against what
	// actually arrived.
	Rich bool
}

// stored reports whether the message has anything a messages row can show.
func (e extracted) stored() bool { return e.Content != "" || e.Media != nil }

// storedKind is the value for messages.kind: empty for the basic kinds.
func (e extracted) storedKind() string {
	if e.Rich {
		return e.Kind
	}
	return ""
}

type mediaRef struct {
	Type, Filename, URL    string
	Key, SHA256, EncSHA256 []byte
	Length                 uint64
}

// extractor recognizes one message type. Adding support for a new type means
// adding one function to extractors.
type extractor func(m *waE2E.Message) (extracted, bool)

var extractors = []extractor{
	extractText,
	extractImage,
	extractVideo,
	extractAudio,
	extractDocument,
	extractSticker,
	extractProduct,
	extractInteractive,
	extractTemplate,
	extractButtons,
	extractList,
	extractOrder,
	extractReply,
	extractLocation,
	extractContacts,
	extractPoll,
	extractEvent,
	extractGroupInvite,
}

// extractMessage renders m. When no extractor knows the message, or one does
// but finds nothing in it, Kind is "unknown:<field>" naming the first
// populated top-level field, or "" when only ignorable fields (reactions,
// protocol messages, key distribution, …) are set.
func extractMessage(m *waE2E.Message) extracted {
	m = unwrapMessage(m)
	if m == nil {
		return extracted{}
	}
	for _, ex := range extractors {
		if e, ok := ex(m); ok {
			if e.stored() {
				return e
			}
			return extracted{Kind: "unknown:" + e.Kind, Rich: true}
		}
	}
	if f := firstContentField(m); f != "" {
		return extracted{Kind: "unknown:" + f, Rich: true}
	}
	return extracted{}
}

// unwrapMessage peels off the containers WhatsApp puts around the real
// message. whatsmeow already does this for live events (UnwrapRaw); history
// sync hands over the raw proto, so both paths go through here.
func unwrapMessage(m *waE2E.Message) *waE2E.Message {
	for i := 0; i < 8 && m != nil; i++ {
		var inner *waE2E.Message
		switch {
		case m.GetDeviceSentMessage() != nil:
			inner = m.GetDeviceSentMessage().GetMessage()
		case m.GetEphemeralMessage() != nil:
			inner = m.GetEphemeralMessage().GetMessage()
		case m.GetViewOnceMessage() != nil:
			inner = m.GetViewOnceMessage().GetMessage()
		case m.GetViewOnceMessageV2() != nil:
			inner = m.GetViewOnceMessageV2().GetMessage()
		case m.GetViewOnceMessageV2Extension() != nil:
			inner = m.GetViewOnceMessageV2Extension().GetMessage()
		case m.GetDocumentWithCaptionMessage() != nil:
			inner = m.GetDocumentWithCaptionMessage().GetMessage()
		case m.GetGroupMentionedMessage() != nil:
			inner = m.GetGroupMentionedMessage().GetMessage()
		case m.GetBotInvokeMessage() != nil:
			inner = m.GetBotInvokeMessage().GetMessage()
		case m.GetLottieStickerMessage() != nil:
			inner = m.GetLottieStickerMessage().GetMessage()
		case m.GetAssociatedChildMessage() != nil:
			inner = m.GetAssociatedChildMessage().GetMessage()
		}
		if inner == nil {
			return m
		}
		m = inner
	}
	return m
}

// ignoredFields are top-level fields that carry no message of their own:
// they're metadata, or events the bridge handles (or deliberately drops)
// elsewhere. A message with only these is not "unhandled".
var ignoredFields = map[protoreflect.Name]bool{
	"messageContextInfo":                         true,
	"protocolMessage":                            true,
	"reactionMessage":                            true,
	"encReactionMessage":                         true,
	"senderKeyDistributionMessage":               true,
	"fastRatchetKeySenderKeyDistributionMessage": true,
	"pollUpdateMessage":                          true,
	"keepInChatMessage":                          true,
	"pinInChatMessage":                           true,
	"encCommentMessage":                          true,
	"encEventResponseMessage":                    true,
	"albumMessage":                               true,
	"call":                                       true,
	"secretEncryptedMessage":                     true,
	"editedMessage":                              true,
}

func firstContentField(m *waE2E.Message) string {
	var name string
	m.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		if ignoredFields[fd.Name()] {
			return true
		}
		name = string(fd.Name())
		return false
	})
	return name
}

// quotedMessageID returns the stanza ID of the message m quotes, or "". The quote
// lives in the ContextInfo of whichever sub-message is set (text, image,
// product, …), so every populated top-level field is checked.
func quotedMessageID(m *waE2E.Message) string {
	m = unwrapMessage(m)
	if m == nil {
		return ""
	}
	var id string
	m.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if fd.Message() == nil || fd.IsList() || fd.IsMap() {
			return true
		}
		ctxFD := fd.Message().Fields().ByName("contextInfo")
		if ctxFD == nil || !v.Message().Has(ctxFD) {
			return true
		}
		if ci, ok := v.Message().Get(ctxFD).Message().Interface().(*waE2E.ContextInfo); ok &&
			ci.GetQuotedMessage() != nil && ci.GetStanzaID() != "" {
			id = ci.GetStanzaID()
			return false
		}
		return true
	})
	return id
}

// richJSON is m as protojson with every bytes field removed. That drops media
// keys (which decrypt the file on the CDN, and which /api/query deliberately
// hides), thumbnails and hashes. The media columns of the row keep what is
// needed for downloading.
func richJSON(m *waE2E.Message) string {
	m = unwrapMessage(m)
	if m == nil {
		return ""
	}
	c := proto.Clone(m).(*waE2E.Message)
	clearBytes(c.ProtoReflect())
	b, err := protojson.Marshal(c)
	if err != nil {
		return ""
	}
	return string(b)
}

func clearBytes(m protoreflect.Message) {
	var drop []protoreflect.FieldDescriptor
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsMap():
			if fd.MapValue().Kind() == protoreflect.BytesKind {
				drop = append(drop, fd)
			} else if fd.MapValue().Message() != nil {
				v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
					clearBytes(mv.Message())
					return true
				})
			}
		case fd.Kind() == protoreflect.BytesKind:
			drop = append(drop, fd)
		case fd.Message() != nil && fd.IsList():
			l := v.List()
			for i := 0; i < l.Len(); i++ {
				clearBytes(l.Get(i).Message())
			}
		case fd.Message() != nil:
			clearBytes(v.Message())
		}
		return true
	})
	for _, fd := range drop {
		m.Clear(fd)
	}
}

// --- media ---------------------------------------------------------------

type waMedia interface {
	GetURL() string
	GetDirectPath() string
	GetMediaKey() []byte
	GetFileSHA256() []byte
	GetFileEncSHA256() []byte
	GetFileLength() uint64
}

func newMediaRef(typ, filename string, m waMedia) *mediaRef {
	url := m.GetURL()
	if url == "" && m.GetDirectPath() != "" {
		url = "https://mmg.whatsapp.net" + m.GetDirectPath()
	}
	if url == "" && len(m.GetMediaKey()) == 0 {
		return nil // also the case for a typed nil, whose getters return zero values
	}
	return &mediaRef{
		Type: typ, Filename: filename, URL: url,
		Key: m.GetMediaKey(), SHA256: m.GetFileSHA256(), EncSHA256: m.GetFileEncSHA256(),
		Length: m.GetFileLength(),
	}
}

func stamp() string { return time.Now().Format("20060102_150405") }

func imageRef(img *waE2E.ImageMessage) *mediaRef {
	return newMediaRef("image", "image_"+stamp()+".jpg", img)
}

func videoRef(vid *waE2E.VideoMessage) *mediaRef {
	return newMediaRef("video", "video_"+stamp()+".mp4", vid)
}

func documentRef(doc *waE2E.DocumentMessage) *mediaRef {
	name := doc.GetFileName()
	if name == "" {
		name = "document_" + stamp()
	}
	return newMediaRef("document", name, doc)
}

// firstMedia returns the first non-nil ref.
func firstMedia(refs ...*mediaRef) *mediaRef {
	for _, r := range refs {
		if r != nil {
			return r
		}
	}
	return nil
}

// --- text helpers ----------------------------------------------------------

type textBuilder struct{ parts []string }

func (b *textBuilder) add(s string) {
	if s = strings.TrimSpace(s); s != "" {
		b.parts = append(b.parts, s)
	}
}

// buttons adds one "[Botões: a | b]" line for the labels that aren't empty.
func (b *textBuilder) buttons(labels []string) {
	var keep []string
	for _, l := range labels {
		if l = strings.TrimSpace(l); l != "" {
			keep = append(keep, l)
		}
	}
	if len(keep) > 0 {
		b.add("[Botões: " + strings.Join(keep, " | ") + "]")
	}
}

func (b *textBuilder) String() string { return strings.Join(b.parts, "\n") }

// tagged returns "[tag] s", or just "[tag]" when s is empty.
func tagged(tag, s string) string {
	if s = strings.TrimSpace(s); s != "" {
		return tag + " " + s
	}
	return tag
}

// formatPrice renders WhatsApp's amount×1000 as "ARS 120000" or "BRL 9.90".
func formatPrice(amount1000 int64, currency string) string {
	if amount1000 <= 0 {
		return ""
	}
	whole, cents := amount1000/1000, (amount1000%1000)/10
	s := fmt.Sprintf("%d", whole)
	if cents != 0 {
		s = fmt.Sprintf("%d.%02d", whole, cents)
	}
	if currency != "" {
		s = currency + " " + s
	}
	return s
}

func withURL(label, url string) string {
	if url == "" {
		return label
	}
	if label == "" {
		return url
	}
	return label + " (" + url + ")"
}

func locationText(loc *waE2E.LocationMessage) string {
	if loc == nil {
		return ""
	}
	var b textBuilder
	b.add(tagged("[Localização]", strings.TrimSpace(loc.GetName()+" "+loc.GetAddress())))
	if loc.DegreesLatitude != nil || loc.DegreesLongitude != nil {
		b.add(fmt.Sprintf("%.6f,%.6f", loc.GetDegreesLatitude(), loc.GetDegreesLongitude()))
	}
	b.add(loc.GetURL())
	b.add(loc.GetComment())
	return b.String()
}

// --- extractors ------------------------------------------------------------

func extractText(m *waE2E.Message) (extracted, bool) {
	if t := m.GetConversation(); t != "" {
		return extracted{Kind: "text", Content: t}, true
	}
	if ext := m.GetExtendedTextMessage(); ext != nil {
		return extracted{Kind: "text", Content: ext.GetText()}, true
	}
	return extracted{}, false
}

func extractImage(m *waE2E.Message) (extracted, bool) {
	img := m.GetImageMessage()
	if img == nil {
		return extracted{}, false
	}
	return extracted{Kind: "image", Content: img.GetCaption(), Media: imageRef(img)}, true
}

func extractVideo(m *waE2E.Message) (extracted, bool) {
	vid := m.GetVideoMessage()
	if vid == nil {
		vid = m.GetPtvMessage() // round "video note"
	}
	if vid == nil {
		return extracted{}, false
	}
	return extracted{Kind: "video", Content: vid.GetCaption(), Media: videoRef(vid)}, true
}

func extractAudio(m *waE2E.Message) (extracted, bool) {
	aud := m.GetAudioMessage()
	if aud == nil {
		return extracted{}, false
	}
	return extracted{Kind: "audio", Media: newMediaRef("audio", "audio_"+stamp()+".ogg", aud)}, true
}

func extractDocument(m *waE2E.Message) (extracted, bool) {
	doc := m.GetDocumentMessage()
	if doc == nil {
		return extracted{}, false
	}
	// Title defaults to the file name, which is already in filename, so it
	// only counts as text when it says something else.
	content := doc.GetCaption()
	if content == "" && doc.GetTitle() != doc.GetFileName() {
		content = doc.GetTitle()
	}
	return extracted{Kind: "document", Content: content, Media: documentRef(doc)}, true
}

func extractSticker(m *waE2E.Message) (extracted, bool) {
	st := m.GetStickerMessage()
	if st == nil {
		return extracted{}, false
	}
	return extracted{Kind: "sticker", Media: newMediaRef("sticker", "sticker_"+stamp()+".webp", st)}, true
}

func extractProduct(m *waE2E.Message) (extracted, bool) {
	pm := m.GetProductMessage()
	if pm == nil {
		return extracted{}, false
	}
	return renderProduct(pm), true
}

func renderProduct(pm *waE2E.ProductMessage) extracted {
	p := pm.GetProduct()
	var b textBuilder
	b.add(tagged("[Produto]", p.GetTitle()))
	cur := p.GetCurrencyCode()
	if price := formatPrice(p.GetPriceAmount1000(), cur); price != "" {
		if sale := p.GetSalePriceAmount1000(); sale > 0 && sale != p.GetPriceAmount1000() {
			b.add("Preço: " + formatPrice(sale, cur) + " (de " + price + ")")
		} else {
			b.add("Preço: " + price)
		}
	}
	b.add(p.GetDescription())
	b.add(pm.GetBody())
	b.add(pm.GetFooter())
	if c := pm.GetCatalog(); c != nil && (c.GetTitle() != "" || c.GetDescription() != "") {
		b.add(tagged("[Catálogo]", c.GetTitle()))
		b.add(c.GetDescription())
	}
	b.add(p.GetURL())
	return extracted{
		Kind:    "product",
		Content: b.String(),
		Media:   firstMedia(imageRef(p.GetProductImage()), imageRef(pm.GetCatalog().GetCatalogImage())),
		Rich:    true,
	}
}

func extractInteractive(m *waE2E.Message) (extracted, bool) {
	im := m.GetInteractiveMessage()
	if im == nil {
		return extracted{}, false
	}
	e := renderInteractive(im)
	e.Kind = "interactive"
	return e, true
}

func renderInteractive(im *waE2E.InteractiveMessage) extracted {
	var b textBuilder
	h := im.GetHeader()
	b.add(h.GetTitle())
	b.add(h.GetSubtitle())
	media := firstMedia(imageRef(h.GetImageMessage()), videoRef(h.GetVideoMessage()), documentRef(h.GetDocumentMessage()))
	b.add(locationText(h.GetLocationMessage()))
	if pm := h.GetProductMessage(); pm != nil {
		pe := renderProduct(pm)
		b.add(pe.Content)
		media = firstMedia(media, pe.Media)
	}
	b.add(im.GetBody().GetText())
	b.add(im.GetFooter().GetText())

	if nf := im.GetNativeFlowMessage(); nf != nil {
		var labels []string
		for _, btn := range nf.GetButtons() {
			labels = append(labels, nativeFlowLabel(btn))
		}
		b.buttons(labels)
	}
	if c := im.GetCarouselMessage(); c != nil {
		for i, card := range c.GetCards() {
			ce := renderInteractive(card)
			if ce.Content != "" {
				b.add(fmt.Sprintf("— %d —\n%s", i+1, ce.Content))
			}
			media = firstMedia(media, ce.Media)
		}
	}
	if s := im.GetShopStorefrontMessage(); s != nil {
		b.add(tagged("[Loja]", s.GetID()))
	}
	if col := im.GetCollectionMessage(); col != nil {
		b.add(tagged("[Catálogo]", col.GetID()))
	}
	return extracted{Kind: "interactive", Content: b.String(), Media: media, Rich: true}
}

// nativeFlowLabel reads a native-flow button's visible text (and link, for
// URL buttons) from its JSON parameters. The button's Name is a type such as
// "cta_url" or "quick_reply", which means nothing to a reader.
func nativeFlowLabel(btn *waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton) string {
	var p struct {
		DisplayText string `json:"display_text"`
		URL         string `json:"url"`
		PhoneNumber string `json:"phone_number"`
	}
	_ = json.Unmarshal([]byte(btn.GetButtonParamsJSON()), &p)
	return withURL(p.DisplayText, firstNonEmpty(p.URL, p.PhoneNumber))
}

func firstNonEmpty(ss ...string) string {
	for _, s := range ss {
		if s != "" {
			return s
		}
	}
	return ""
}

func extractTemplate(m *waE2E.Message) (extracted, bool) {
	t := m.GetTemplateMessage()
	if t == nil {
		return extracted{}, false
	}
	if im := t.GetInteractiveMessageTemplate(); im != nil {
		e := renderInteractive(im)
		e.Kind = "template"
		return e, true
	}
	h := t.GetHydratedTemplate()
	if h == nil {
		h = t.GetHydratedFourRowTemplate()
	}
	var b textBuilder
	media := firstMedia(imageRef(h.GetImageMessage()), videoRef(h.GetVideoMessage()), documentRef(h.GetDocumentMessage()))
	if h == nil {
		// A non-hydrated four-row template's text is a server-side
		// localizable reference, not text. Only its media is usable.
		f := t.GetFourRowTemplate()
		media = firstMedia(imageRef(f.GetImageMessage()), videoRef(f.GetVideoMessage()), documentRef(f.GetDocumentMessage()))
	}
	b.add(h.GetHydratedTitleText())
	b.add(locationText(h.GetLocationMessage()))
	b.add(h.GetHydratedContentText())
	b.add(h.GetHydratedFooterText())
	var labels []string
	for _, btn := range h.GetHydratedButtons() {
		switch {
		case btn.GetQuickReplyButton() != nil:
			labels = append(labels, btn.GetQuickReplyButton().GetDisplayText())
		case btn.GetUrlButton() != nil:
			labels = append(labels, withURL(btn.GetUrlButton().GetDisplayText(), btn.GetUrlButton().GetURL()))
		case btn.GetCallButton() != nil:
			labels = append(labels, withURL(btn.GetCallButton().GetDisplayText(), btn.GetCallButton().GetPhoneNumber()))
		}
	}
	b.buttons(labels)
	return extracted{Kind: "template", Content: b.String(), Media: media, Rich: true}, true
}

func extractButtons(m *waE2E.Message) (extracted, bool) {
	bm := m.GetButtonsMessage()
	if bm == nil {
		return extracted{}, false
	}
	var b textBuilder
	b.add(bm.GetText())
	b.add(locationText(bm.GetLocationMessage()))
	b.add(bm.GetContentText())
	b.add(bm.GetFooterText())
	var labels []string
	for _, btn := range bm.GetButtons() {
		labels = append(labels, btn.GetButtonText().GetDisplayText())
	}
	b.buttons(labels)
	media := firstMedia(imageRef(bm.GetImageMessage()), videoRef(bm.GetVideoMessage()), documentRef(bm.GetDocumentMessage()))
	return extracted{Kind: "buttons", Content: b.String(), Media: media, Rich: true}, true
}

func extractList(m *waE2E.Message) (extracted, bool) {
	lm := m.GetListMessage()
	if lm == nil {
		return extracted{}, false
	}
	var b textBuilder
	b.add(lm.GetTitle())
	b.add(lm.GetDescription())
	for _, s := range lm.GetSections() {
		b.add(s.GetTitle())
		for _, r := range s.GetRows() {
			row := "• " + r.GetTitle()
			if d := r.GetDescription(); d != "" {
				row += " — " + d
			}
			b.add(row)
		}
	}
	// Product lists only carry product IDs: names and prices live in the
	// business's catalog, which the message doesn't include.
	if pl := lm.GetProductListInfo(); pl != nil {
		for _, s := range pl.GetProductSections() {
			b.add(fmt.Sprintf("%s [%d produtos]", tagged("[Catálogo]", s.GetTitle()), len(s.GetProducts())))
		}
	}
	b.add(lm.GetFooterText())
	b.buttons([]string{lm.GetButtonText()})
	return extracted{Kind: "list", Content: b.String(), Rich: true}, true
}

func extractOrder(m *waE2E.Message) (extracted, bool) {
	o := m.GetOrderMessage()
	if o == nil {
		return extracted{}, false
	}
	var b textBuilder
	b.add(tagged("[Pedido]", o.GetOrderTitle()))
	if n := o.GetItemCount(); n > 0 {
		b.add(fmt.Sprintf("Itens: %d", n))
	}
	if total := formatPrice(o.GetTotalAmount1000(), o.GetTotalCurrencyCode()); total != "" {
		b.add("Total: " + total)
	}
	b.add(o.GetMessage())
	return extracted{Kind: "order", Content: b.String(), Rich: true}, true
}

// extractReply covers the messages sent when someone taps a button or picks a
// list row. Their text is what was chosen.
func extractReply(m *waE2E.Message) (extracted, bool) {
	var text string
	switch {
	case m.GetButtonsResponseMessage() != nil:
		text = m.GetButtonsResponseMessage().GetSelectedDisplayText()
	case m.GetTemplateButtonReplyMessage() != nil:
		text = m.GetTemplateButtonReplyMessage().GetSelectedDisplayText()
	case m.GetListResponseMessage() != nil:
		lr := m.GetListResponseMessage()
		text = lr.GetTitle()
		if d := lr.GetDescription(); d != "" {
			text += " — " + d
		}
	case m.GetInteractiveResponseMessage() != nil:
		ir := m.GetInteractiveResponseMessage()
		text = ir.GetBody().GetText()
	default:
		return extracted{}, false
	}
	return extracted{Kind: "reply", Content: strings.TrimSpace(text), Rich: true}, true
}

func extractLocation(m *waE2E.Message) (extracted, bool) {
	if loc := m.GetLocationMessage(); loc != nil {
		return extracted{Kind: "location", Content: locationText(loc), Rich: true}, true
	}
	if ll := m.GetLiveLocationMessage(); ll != nil {
		var b textBuilder
		b.add(tagged("[Localização em tempo real]", ll.GetCaption()))
		b.add(fmt.Sprintf("%.6f,%.6f", ll.GetDegreesLatitude(), ll.GetDegreesLongitude()))
		return extracted{Kind: "location", Content: b.String(), Rich: true}, true
	}
	return extracted{}, false
}

func extractContacts(m *waE2E.Message) (extracted, bool) {
	var contacts []*waE2E.ContactMessage
	var b textBuilder
	switch {
	case m.GetContactMessage() != nil:
		contacts = []*waE2E.ContactMessage{m.GetContactMessage()}
	case m.GetContactsArrayMessage() != nil:
		contacts = m.GetContactsArrayMessage().GetContacts()
		b.add(tagged("[Contatos]", m.GetContactsArrayMessage().GetDisplayName()))
	default:
		return extracted{}, false
	}
	for _, c := range contacts {
		line := tagged("[Contato]", c.GetDisplayName())
		if phones := vcardPhones(c.GetVcard()); len(phones) > 0 {
			line += ": " + strings.Join(phones, ", ")
		}
		b.add(line)
	}
	return extracted{Kind: "contact", Content: b.String(), Rich: true}, true
}

// vcardPhones returns the values of a vCard's TEL lines
// ("TEL;type=CELL;waid=5521…:+55 21 …" → "+55 21 …").
func vcardPhones(vcard string) []string {
	var out []string
	for _, line := range strings.Split(vcard, "\n") {
		line = strings.TrimSpace(line)
		upper := strings.ToUpper(line)
		if !strings.HasPrefix(upper, "TEL") && !strings.Contains(upper, ".TEL") {
			continue
		}
		if i := strings.LastIndex(line, ":"); i >= 0 && i < len(line)-1 {
			out = append(out, strings.TrimSpace(line[i+1:]))
		}
	}
	return out
}

func extractPoll(m *waE2E.Message) (extracted, bool) {
	var p *waE2E.PollCreationMessage
	for _, cand := range []*waE2E.PollCreationMessage{
		m.GetPollCreationMessage(), m.GetPollCreationMessageV2(), m.GetPollCreationMessageV3(),
		m.GetPollCreationMessageV4().GetMessage().GetPollCreationMessage(),
		m.GetPollCreationMessageV5(), m.GetPollCreationMessageV6(),
	} {
		if cand != nil {
			p = cand
			break
		}
	}
	if p == nil {
		return extracted{}, false
	}
	var b textBuilder
	b.add(tagged("[Enquete]", p.GetName()))
	for _, o := range p.GetOptions() {
		b.add("• " + o.GetOptionName())
	}
	return extracted{Kind: "poll", Content: b.String(), Rich: true}, true
}

func extractEvent(m *waE2E.Message) (extracted, bool) {
	ev := m.GetEventMessage()
	if ev == nil {
		return extracted{}, false
	}
	var b textBuilder
	title := tagged("[Evento]", ev.GetName())
	if ev.GetIsCanceled() {
		title += " (cancelado)"
	}
	b.add(title)
	if st := ev.GetStartTime(); st > 0 {
		when := time.Unix(st, 0).Format("2006-01-02 15:04")
		if et := ev.GetEndTime(); et > 0 {
			when += " – " + time.Unix(et, 0).Format("2006-01-02 15:04")
		}
		b.add(when)
	}
	b.add(ev.GetDescription())
	b.add(locationText(ev.GetLocation()))
	b.add(ev.GetJoinLink())
	return extracted{Kind: "event", Content: b.String(), Rich: true}, true
}

func extractGroupInvite(m *waE2E.Message) (extracted, bool) {
	gi := m.GetGroupInviteMessage()
	if gi == nil {
		return extracted{}, false
	}
	var b textBuilder
	b.add(tagged("[Convite de grupo]", gi.GetGroupName()))
	b.add(gi.GetCaption())
	return extracted{Kind: "group_invite", Content: b.String(), Rich: true}, true
}

// columns spreads a ref into the messages media columns; all zero for nil.
func (r *mediaRef) columns() (mediaType, filename, url string, key, sha256, encSHA256 []byte, length uint64) {
	if r == nil {
		return "", "", "", nil, nil, nil, 0
	}
	return r.Type, r.Filename, r.URL, r.Key, r.SHA256, r.EncSHA256, r.Length
}
